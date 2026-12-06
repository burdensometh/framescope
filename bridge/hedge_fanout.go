package bridge

import (
	"context"
	"time"

	"framescope/metadata"
	"framescope/protocol"
)

// Hedge runs one budget-constrained hedge through the fan-out using its
// clock, shared parent budget, return reserve and invoker. It is the
// fan-out-lifecycle form: the run is bound to the fan-out root context, so
// Stop cancels it, and the Stop-vs-hedge-timer race is arbitrated by
// hedgeArm's mutex, guaranteeing the backup side effect starts at most once
// and never after cancellation won the arbitration.
//
// Receipts are returned in completion order; exactly the first acceptable
// receipt has Committed set and the losing attempt is canceled with an
// explainable receipt retained.
func (f *Fanout) Hedge(request Request, delay time.Duration) []Receipt {
	return f.HedgeOutcome(context.Background(), request, HedgePolicy{Delay: delay}).Receipts
}

// HedgeContext is the context-explicit form of Hedge. The supplied context
// additionally cancels the run; the fan-out root context (and Stop) still
// applies.
func (f *Fanout) HedgeContext(ctx context.Context, request Request, delay time.Duration) []Receipt {
	return f.HedgeOutcome(ctx, request, HedgePolicy{Delay: delay}).Receipts
}

// HedgeWithPolicy runs the hedge with a full policy override.
func (f *Fanout) HedgeWithPolicy(request Request, policy HedgePolicy) []Receipt {
	return f.HedgeOutcome(context.Background(), request, policy).Receipts
}

// RunHedge runs the fan-out hedge and returns the stable aggregated Result
// of all attempt receipts (the committed winner is also marked Committed on
// its receipt inside the aggregate).
func (f *Fanout) RunHedge(request Request, delay time.Duration) Result {
	return f.HedgeOutcome(context.Background(), request, HedgePolicy{Delay: delay}).Aggregated
}

// HedgeOutcome is the rich form of Fanout.Hedge.
func (f *Fanout) HedgeOutcome(ctx context.Context, request Request, policy HedgePolicy) HedgeOutcome {
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	if f.stopped {
		at := f.clock.Now()
		receipt := Receipt{
			Branch:    request.Branch,
			Attempt:   primaryAttemptOf(request.Attempt),
			Started:   at,
			Finished:  at,
			Status:    protocol.ErrorStatus(protocol.CodeCanceled, ErrStopped.Error()),
			Header:    metadata.Empty(),
			Trailer:   metadata.Empty(),
			Committed: false,
		}
		f.mu.Unlock()
		return HedgeOutcome{
			Branch:       request.Branch,
			Receipts:     []Receipt{receipt},
			Status:       receipt.Status.Clone(),
			Aggregated:   Aggregate([]Receipt{receipt}),
			Hedge:        HedgeCanceled,
			HedgeDelay:   policy.Delay,
			StartedAt:    at,
			FinishedAt:   at,
			CancelReason: ErrStopped.Error(),
		}
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	key := "hedge:" + request.Branch + "#" + attemptString(request.Attempt)
	f.inflight[key] = cancelRun
	f.mu.Unlock()

	// Bind the run to the fan-out root lifecycle: Stop cancels f.ctx even
	// when the caller passed context.Background.
	stopWatcher := make(chan struct{})
	go func() {
		select {
		case <-f.ctx.Done():
			cancelRun()
		case <-stopWatcher:
		}
	}()

	hedger := NewHedger(f.clock, f.parent, f.reserve, f.invoker, policy)
	out := hedger.HedgeOutcome(runCtx, request)

	close(stopWatcher)
	cancelRun()

	f.mu.Lock()
	delete(f.inflight, key)
	f.mu.Unlock()
	return out
}
