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
	cancel   context.CancelCauseFunc
	stopped  bool
	inflight map[string]context.CancelCauseFunc
	// cause is the chain identifier handed to every in-flight branch when the
	// fan-out stops. It is empty while the fan-out is running.
	cause protocol.CauseReceipt
}

func NewFanout(clock deadline.Clock, parent deadline.Budget, reserve time.Duration, invoker Invoker) *Fanout {
	if clock == nil {
		clock = deadline.RealClock{}
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Fanout{clock: clock, parent: parent, reserve: reserve, invoker: invoker, ctx: ctx, cancel: cancel, inflight: make(map[string]context.CancelCauseFunc)}
}

func (f *Fanout) Stop() int {
	return f.StopWithCause(protocol.NewCauseReceipt("", protocol.CauseLocalCancel, "fan-out stopped"))
}

// StopWithCause stops the fan-out and publishes receipt as the causal chain
// shared by every branch that is canceled as a result. Passing an existing
// receipt (for example one received from an ancestor) keeps one chain ID all
// the way down.
func (f *Fanout) StopWithCause(receipt protocol.CauseReceipt) int {
	if receipt.Normalize().ID == "" {
		return f.Stop()
	}
	receipt = receipt.Normalize()
	if receipt.Hop == "" {
		receipt.Hop = protocol.CallID("fanout")
	}
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		return 0
	}
	f.stopped = true
	f.cause = receipt
	count := len(f.inflight)
	causeErr := protocol.NewCauseError(receipt)
	for _, cancel := range f.inflight {
		// Cancel each branch with the receipt itself so context.Cause exposes
		// the chain even though the branch ctx is a child of f.ctx.
		cancel(causeErr)
	}
	f.inflight = make(map[string]context.CancelCauseFunc)
	f.cancel(causeErr)
	f.mu.Unlock()
	return count
}

// CauseID returns the chain identifier published by Stop, if any.
func (f *Fanout) CauseID() protocol.CauseID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cause.ID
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
	ctx, cancel := context.WithCancelCause(f.ctx)
	key := request.Branch + "#" + attemptString(request.Attempt)
	if old := f.inflight[key]; old != nil {
		old(nil)
	}
	f.inflight[key] = cancel
	out := make(chan Receipt, 1)
	f.mu.Unlock()
	go func() {
		receipt := f.invoker.Invoke(ctx, request, budget)
		receipt = attachContextCause(ctx, request, receipt)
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
			// A branch rejected before starting is explained by the fan-out's
			// own state: deadline budget, or an ancestor/fan-out stop.
			code, kind := protocol.CodeDeadlineExceeded, protocol.CauseDeadline
			if err == ErrStopped {
				code, kind = protocol.CodeCanceled, protocol.CauseParentCancel
			}
			receipt := protocol.NewCauseReceipt(protocol.CallID(request.Branch), kind, err.Error())
			immediate = append(immediate, Receipt{Branch: request.Branch, Attempt: request.Attempt, Status: protocol.ErrorStatus(code, err.Error())}.WithCause(receipt))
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

// attachContextCause joins a branch result to the chain that canceled it. The
// invoker may already have attached a receipt; in that case it is kept.
func attachContextCause(ctx context.Context, request Request, receipt Receipt) Receipt {
	if receipt.Success() || receipt.Cause != "" {
		return receipt
	}
	chain, ok := protocol.CauseReceiptFromContext(ctx)
	if !ok {
		return receipt
	}
	direct := protocol.CauseParentCancel
	switch receipt.Status.Code {
	case protocol.CodeDeadlineExceeded:
		direct = protocol.CauseDeadline
	case protocol.CodeUnavailable:
		direct = protocol.CauseTransport
	}
	hop := protocol.CallID(request.Branch)
	return receipt.WithCause(chain.AtHop(hop, direct, receipt.Status.Message))
}

func (f *Fanout) Inflight() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.inflight)
}
