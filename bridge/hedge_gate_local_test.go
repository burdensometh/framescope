package bridge

import (
	"context"
	"sync"
	"testing"
	"time"

	"framescope/deadline"
)

// TestLocalHedgeArmLinearizesTimerAndCancel exercises the exact race
// arbitration the spec calls out: the timer-fire decision and parent
// cancellation both transition hedgeArm under its mutex, so exactly one
// side wins the pending decision and a launch can never be issued after
// cancellation won.
func TestLocalHedgeArmLinearizesTimerAndCancel(t *testing.T) {
	clock := deadline.NewManualClock(time.Unix(0, 0))
	budget := deadline.Budget{Deadline: clock.Now().Add(time.Hour)}
	for i := 0; i < 200; i++ {
		arm := newHedgeArm(clock, time.Millisecond)
		var wg sync.WaitGroup
		var launch bool
		var launchReason string
		var cancelWon bool
		wg.Add(2)
		go func() {
			defer wg.Done()
			launch, launchReason = arm.fire(clock.Now(), budget, 0, context.Background())
		}()
		go func() {
			defer wg.Done()
			cancelWon = arm.cancel()
		}()
		wg.Wait()
		arm.stopTimer()
		if launch == cancelWon {
			t.Fatalf("iteration %d: expected exactly one arbitration winner, launch=%v cancelWon=%v reason=%q phase=%d",
				i, launch, cancelWon, launchReason, arm.phaseOf())
		}
		if launch && arm.phaseOf() != armLaunched {
			t.Fatalf("iteration %d: launch reported but phase=%d", i, arm.phaseOf())
		}
		if cancelWon && arm.phaseOf() != armCanceled {
			t.Fatalf("iteration %d: cancel reported but phase=%d", i, arm.phaseOf())
		}
	}
}

// TestLocalHedgeBudgetAllowsReserveRule pins the return-trip accounting.
func TestLocalHedgeBudgetAllowsReserveRule(t *testing.T) {
	now := time.Unix(100, 0)
	budget := deadline.Budget{Deadline: now.Add(100 * time.Millisecond), StartBy: now.Add(20 * time.Millisecond), Reserve: 80 * time.Millisecond}
	if !hedgeBudgetAllows(budget, now, 10*time.Millisecond) {
		t.Fatal("t0 with 10ms work must fit before StartBy=t0+20ms")
	}
	if hedgeBudgetAllows(budget, now.Add(30*time.Millisecond), 10*time.Millisecond) {
		t.Fatal("t0+30 with 10ms work must not fit StartBy=t0+20ms")
	}
	if !hedgeBudgetAllows(deadline.Budget{}, now, time.Hour) {
		t.Fatal("budget without deadline always allows")
	}
}
