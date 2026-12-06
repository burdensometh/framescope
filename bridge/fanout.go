package bridge

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

var ErrStopped = errors.New("bridge: fan-out stopped")

type Request struct {
	Branch      string
	Attempt     protocol.Attempt
	Payload     []byte
	Metadata    metadata.Bag
	Timeout     time.Duration
	MinimumWork time.Duration
	// HedgeDelay, when positive and a request is started through Fanout.Start,
	// enables a single budget-constrained backup attempt after this grace
	// period. The dedicated Hedger/Fanout.Hedge entry points use
	// HedgePolicy.Delay instead.
	HedgeDelay time.Duration
}

type Invoker interface {
	Invoke(context.Context, Request, deadline.Budget) Receipt
}

type InvokerFunc func(context.Context, Request, deadline.Budget) Receipt

func (f InvokerFunc) Invoke(ctx context.Context, r Request, b deadline.Budget) Receipt {
	return f(ctx, r, b)
}

type Fanout struct {
	mu       sync.Mutex
	clock    deadline.Clock
	parent   deadline.Budget
	reserve  time.Duration
	invoker  Invoker
	ctx      context.Context
	cancel   context.CancelFunc
	stopped  bool
	inflight map[string]context.CancelFunc
}

func NewFanout(clock deadline.Clock, parent deadline.Budget, reserve time.Duration, invoker Invoker) *Fanout {
	if clock == nil {
		clock = deadline.RealClock{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Fanout{clock: clock, parent: parent, reserve: reserve, invoker: invoker, ctx: ctx, cancel: cancel, inflight: make(map[string]context.CancelFunc)}
}

func (f *Fanout) Stop() int {
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		return 0
	}
	f.stopped = true
	count := len(f.inflight)
	for _, cancel := range f.inflight {
		cancel()
	}
	f.inflight = make(map[string]context.CancelFunc)
	f.cancel()
	f.mu.Unlock()
	return count
}

func (f *Fanout) Start(request Request) (<-chan Receipt, error) {
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		return nil, ErrStopped
	}
	budget, err := deadline.Child(f.parent, f.clock.Now(), request.Timeout, f.reserve, request.MinimumWork)
	if err != nil {
		f.mu.Unlock()
		return nil, err
	}
	ctx, cancel := context.WithCancel(f.ctx)
	key := request.Branch + "#" + attemptString(request.Attempt)
	if old := f.inflight[key]; old != nil {
		old()
	}
	f.inflight[key] = cancel
	out := make(chan Receipt, 1)
	f.mu.Unlock()
	invoker := f.invoker
	if request.HedgeDelay > 0 {
		// The Start channel carries exactly the one committed business
		// receipt; the hedge orchestrator owns winner selection and
		// cancellation of the losing attempt.
		invoker = HedgedInvoker{Clock: f.clock, Delay: request.HedgeDelay, Base: f.invoker}
	}
	go func() {
		receipt := invoker.Invoke(ctx, request, budget)
		f.mu.Lock()
		delete(f.inflight, key)
		f.mu.Unlock()
		out <- receipt
		close(out)
	}()
	return out, nil
}

func (f *Fanout) RunAll(requests []Request) Result {
	ordered := append([]Request(nil), requests...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Branch < ordered[j].Branch })
	channels := make([]<-chan Receipt, 0, len(ordered))
	var immediate []Receipt
	for _, request := range ordered {
		ch, err := f.Start(request)
		if err != nil {
			immediate = append(immediate, Receipt{Branch: request.Branch, Attempt: request.Attempt, Status: protocol.ErrorStatus(protocol.CodeDeadlineExceeded, err.Error())})
			continue
		}
		channels = append(channels, ch)
	}
	receipts := immediate
	for _, ch := range channels {
		receipts = append(receipts, <-ch)
	}
	return Aggregate(receipts)
}

func (f *Fanout) Inflight() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.inflight)
}
