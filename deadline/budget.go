package deadline

import (
	"errors"
	"fmt"
	"time"
)

var ErrInsufficientBudget = errors.New("deadline: insufficient budget")

type Source uint8

const (
	NoDeadline Source = iota
	ParentDeadline
	RequestedDeadline
	RequestedTimeout
)

func (s Source) String() string {
	switch s {
	case ParentDeadline:
		return "parent"
	case RequestedDeadline:
		return "requested-deadline"
	case RequestedTimeout:
		return "requested-timeout"
	default:
		return "none"
	}
}

type Request struct {
	Parent        time.Time
	Requested     time.Time
	Timeout       time.Duration
	ReturnReserve time.Duration
	MinimumWork   time.Duration
}

type Budget struct {
	Deadline time.Time
	StartBy  time.Time
	Source   Source
	Reserve  time.Duration
}

func (b Budget) HasDeadline() bool { return !b.Deadline.IsZero() }

func (b Budget) Remaining(now time.Time) time.Duration {
	if b.Deadline.IsZero() {
		return time.Duration(1<<63 - 1)
	}
	return b.Deadline.Sub(now)
}

func (b Budget) Expired(now time.Time) bool {
	return !b.Deadline.IsZero() && !now.Before(b.Deadline)
}

func Compute(now time.Time, request Request) (Budget, error) {
	deadline := time.Time{}
	source := NoDeadline
	choose := func(candidate time.Time, candidateSource Source) {
		if candidate.IsZero() {
			return
		}
		if deadline.IsZero() || candidate.Before(deadline) {
			deadline = candidate
			source = candidateSource
		}
	}
	choose(request.Parent, ParentDeadline)
	choose(request.Requested, RequestedDeadline)
	if request.Timeout > 0 {
		choose(now.Add(request.Timeout), RequestedTimeout)
	}
	if deadline.IsZero() {
		return Budget{Source: NoDeadline}, nil
	}
	if request.ReturnReserve < 0 || request.MinimumWork < 0 {
		return Budget{}, fmt.Errorf("%w: negative requirement", ErrInsufficientBudget)
	}
	startBy := deadline.Add(-request.ReturnReserve)
	if now.Add(request.MinimumWork).After(startBy) {
		return Budget{}, fmt.Errorf("%w: remaining=%s reserve=%s minimum=%s", ErrInsufficientBudget, deadline.Sub(now), request.ReturnReserve, request.MinimumWork)
	}
	return Budget{Deadline: deadline, StartBy: startBy, Source: source, Reserve: request.ReturnReserve}, nil
}

func Child(parent Budget, now time.Time, timeout, reserve, minimum time.Duration) (Budget, error) {
	return Compute(now, Request{
		Parent:        parent.Deadline,
		Timeout:       timeout,
		ReturnReserve: reserve,
		MinimumWork:   minimum,
	})
}
