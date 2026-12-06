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
	inflight map[string]*inflightBranch
	// Policy, when non-nil, is applied by RunAll after every submitted
	// branch has settled. RunAllWithPolicy passes an explicit policy and
	// takes precedence over this field. Set it before calling RunAll; it
	// is not safe to mutate concurrently with a run.
	Policy Policy
}

// inflightBranch tracks one active Start generation for a stable key
// (Branch#Attempt). The goroutine owns its entry pointer and deletes the
// map key only when the map still points at that same entry: when a
// duplicate Start supersedes an older generation, the older goroutine must
// not remove the newer branch's cancellation handle.
type inflightBranch struct {
	cancel context.CancelFunc
}

func NewFanout(clock deadline.Clock, parent deadline.Budget, reserve time.Duration, invoker Invoker) *Fanout {
	if clock == nil {
		clock = deadline.RealClock{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Fanout{clock: clock, parent: parent, reserve: reserve, invoker: invoker, ctx: ctx, cancel: cancel, inflight: make(map[string]*inflightBranch)}
}

func (f *Fanout) Stop() int {
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		return 0
	}
	f.stopped = true
	count := len(f.inflight)
	for _, branch := range f.inflight {
		branch.cancel()
	}
	f.inflight = make(map[string]*inflightBranch)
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
	entry := &inflightBranch{cancel: cancel}
	if old := f.inflight[key]; old != nil {
		// A duplicate branch/attempt supersedes the previous generation:
		// cancel it so a cancel-aware invoker settles deterministically.
		old.cancel()
	}
	f.inflight[key] = entry
	out := make(chan Receipt, 1)
	f.mu.Unlock()
	go func() {
		receipt := f.invoker.Invoke(ctx, request, budget)
		f.mu.Lock()
		if current := f.inflight[key]; current == entry {
			delete(f.inflight, key)
		}
		f.mu.Unlock()
		out <- receipt
		close(out)
	}()
	return out, nil
}

// RunAll starts every request in stable Branch order, drains every returned
// channel (so no submitted branch is lost, including late failures), and
// aggregates the complete receipt set. When f.Policy is set its contract
// verdict is applied to the result.
func (f *Fanout) RunAll(requests []Request) Result {
	return f.collect(requests, f.Policy)
}

// RunAllWithPolicy behaves like RunAll but evaluates policy against the
// complete receipt set. The policy never causes branches to be cancelled or
// dropped: all submitted branches run to a receipt before aggregation.
func (f *Fanout) RunAllWithPolicy(requests []Request, policy Policy) Result {
	return f.collect(requests, policy)
}

// RunContract runs the headline call contract directly: at least quorum
// successful receipts AND the named primary branch's canonical receipt
// must succeed. For fully composable policies use RunAllWithPolicy.
func (f *Fanout) RunContract(requests []Request, quorum int, primary string) Result {
	return f.RunAllWithPolicy(requests, QuorumWithPrimary(quorum, primary))
}

func (f *Fanout) collect(requests []Request, policy Policy) Result {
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
	return AggregateWith(receipts, policy)
}

func (f *Fanout) Inflight() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.inflight)
}
