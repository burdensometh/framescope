package bridge

import (
	"context"
	"time"

	"framescope/deadline"
	"framescope/protocol"
)

type RetryPolicy struct {
	MaxAttempts int
	Backoff     func(protocol.Attempt) time.Duration
	Retryable   func(protocol.Status) bool
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts: 2,
		Backoff:     func(attempt protocol.Attempt) time.Duration { return time.Duration(attempt) * time.Millisecond },
		Retryable:   func(status protocol.Status) bool { return status.Code == protocol.CodeUnavailable },
	}
}

type RetryingInvoker struct {
	Clock  deadline.Clock
	Base   Invoker
	Policy RetryPolicy
}

func (r RetryingInvoker) Invoke(ctx context.Context, request Request, budget deadline.Budget) Receipt {
	policy := r.Policy
	if policy.MaxAttempts <= 0 {
		policy = DefaultRetryPolicy()
	}
	clock := r.Clock
	if clock == nil {
		clock = deadline.RealClock{}
	}
	var last Receipt
	for i := 1; i <= policy.MaxAttempts; i++ {
		request.Attempt = protocol.Attempt(i)
		if budget.Expired(clock.Now()) {
			return Receipt{Branch: request.Branch, Attempt: request.Attempt, Status: protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "retry budget exhausted")}
		}
		last = r.Base.Invoke(ctx, request, budget)
		if last.Success() || !policy.Retryable(last.Status) {
			return last
		}
		if i == policy.MaxAttempts {
			break
		}
		backoff := policy.Backoff(protocol.Attempt(i))
		if budget.HasDeadline() && clock.Now().Add(backoff).After(budget.StartBy) {
			break
		}
		timer := clock.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Receipt{Branch: request.Branch, Attempt: request.Attempt, Status: protocol.ErrorStatus(protocol.CodeCanceled, ctx.Err().Error())}
		case <-timer.C():
		}
	}
	return last
}
