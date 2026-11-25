package deadline

import (
	"errors"
	"testing"
	"time"
)

func TestComputeChoosesEarliestAndReservesReturn(t *testing.T) {
	now := time.Unix(100, 0)
	budget, err := Compute(now, Request{Parent: now.Add(10 * time.Second), Timeout: 5 * time.Second, ReturnReserve: time.Second, MinimumWork: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if budget.Source != RequestedTimeout || !budget.Deadline.Equal(now.Add(5*time.Second)) || !budget.StartBy.Equal(now.Add(4*time.Second)) {
		t.Fatalf("bad budget: %#v", budget)
	}
	_, err = Compute(now, Request{Parent: now.Add(2 * time.Second), ReturnReserve: time.Second, MinimumWork: 2 * time.Second})
	if !errors.Is(err, ErrInsufficientBudget) {
		t.Fatalf("want insufficient budget, got %v", err)
	}
}

func TestManualClockControllerExpiresExactlyOnce(t *testing.T) {
	start := time.Unix(0, 0)
	clock := NewManualClock(start)
	fired := make(chan time.Time, 2)
	controller := NewController(clock, Budget{Deadline: start.Add(time.Second)}, func(at time.Time) { fired <- at })
	clock.Advance(999 * time.Millisecond)
	if controller.Expired() {
		t.Fatal("expired early")
	}
	clock.Advance(time.Millisecond)
	select {
	case at := <-fired:
		if !at.Equal(start.Add(time.Second)) {
			t.Fatalf("at=%v", at)
		}
	case <-time.After(time.Second):
		t.Fatal("controller did not fire")
	}
	clock.Advance(time.Second)
	select {
	case <-fired:
		t.Fatal("controller fired twice")
	default:
	}
}
