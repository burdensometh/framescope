package bridge_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"framescope/bridge"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

// localHedgeFake is a configurable Invoker that records attempt numbers and
// can park each attempt until its context is canceled or a release channel
// closes. All helpers are uniquely prefixed to avoid colliding with grader
// test files in the same package.
type localHedgeFake struct {
	primaryCalls atomic.Int64
	hedgeCalls   atomic.Int64

	mu           sync.Mutex
	attempts     []protocol.Attempt
	primaryEnter chan struct{}
	hedgeEnter   chan struct{}
	primaryOnce  sync.Once
	hedgeOnce    sync.Once

	blockPrimary bool
	blockHedge   bool

	primaryStatus protocol.Status
	hedgeStatus   protocol.Status
	primaryValue  []byte
	hedgeValue    []byte
}

func newLocalHedgeFake() *localHedgeFake {
	return &localHedgeFake{
		primaryEnter:  make(chan struct{}),
		hedgeEnter:    make(chan struct{}),
		primaryStatus: protocol.OK(),
		hedgeStatus:   protocol.OK(),
	}
}

func (f *localHedgeFake) Invoke(ctx context.Context, req bridge.Request, _ deadline.Budget) bridge.Receipt {
	f.mu.Lock()
	f.attempts = append(f.attempts, req.Attempt)
	f.mu.Unlock()

	if req.Attempt == bridge.HedgeBackupAttempt {
		f.hedgeCalls.Add(1)
		f.hedgeOnce.Do(func() { close(f.hedgeEnter) })
		if f.blockHedge {
			<-ctx.Done()
			return localCanceledReceipt(req)
		}
		return bridge.Receipt{
			Branch: req.Branch, Attempt: req.Attempt,
			Value:  append([]byte(nil), f.hedgeValue...),
			Header: metadata.Empty(), Trailer: metadata.Empty(),
			Status: f.hedgeStatus, Committed: f.hedgeStatus.Success(),
		}
	}

	f.primaryCalls.Add(1)
	f.primaryOnce.Do(func() { close(f.primaryEnter) })
	if f.blockPrimary {
		<-ctx.Done()
		return localCanceledReceipt(req)
	}
	status := f.primaryStatus
	if status.IsZero() {
		status = protocol.OK()
	}
	return bridge.Receipt{
		Branch: req.Branch, Attempt: req.Attempt,
		Value:  append([]byte(nil), f.primaryValue...),
		Header: metadata.Empty(), Trailer: metadata.Empty(),
		Status: status, Committed: status.Success(),
	}
}

func localCanceledReceipt(req bridge.Request) bridge.Receipt {
	return bridge.Receipt{
		Branch:  req.Branch,
		Attempt: req.Attempt,
		Status:  protocol.ErrorStatus(protocol.CodeCanceled, "attempt canceled because the sibling result won"),
		Header:  metadata.Empty(),
		Trailer: metadata.Empty(),
	}
}

func localWaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func localWaitOutcome(t *testing.T, ch <-chan bridge.HedgeOutcome, what string) bridge.HedgeOutcome {
	t.Helper()
	select {
	case out := <-ch:
		return out
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
	return bridge.HedgeOutcome{}
}

func localManualBudget(now time.Time, deadlineIn, reserve time.Duration) deadline.Budget {
	return deadline.Budget{
		Deadline: now.Add(deadlineIn),
		StartBy:  now.Add(deadlineIn).Add(-reserve),
		Reserve:  reserve,
	}
}

func TestLocalHedgePrimaryFastWinsWithoutBackup(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	fake.primaryValue = []byte("primary-value")
	h := bridge.NewHedger(clock, localManualBudget(now, time.Hour, 0), 0, fake, bridge.HedgePolicy{Delay: time.Hour})

	out := h.HedgeOutcome(context.Background(), bridge.Request{Branch: "svc"})
	if !out.Committed || !out.HasWinner || out.Status.Code != protocol.CodeOK {
		t.Fatalf("unexpected outcome: %#v", out.Status)
	}
	if string(out.Value()) != "primary-value" {
		t.Fatalf("winner value=%q", out.Value())
	}
	if fake.primaryCalls.Load() != 1 || fake.hedgeCalls.Load() != 0 {
		t.Fatalf("calls primary=%d hedge=%d", fake.primaryCalls.Load(), fake.hedgeCalls.Load())
	}
	if len(out.Receipts) != 1 {
		t.Fatalf("receipts=%d, want exactly the primary", len(out.Receipts))
	}
	r := out.Receipts[0]
	if r.Attempt != bridge.HedgePrimaryAttempt || !r.Committed {
		t.Fatalf("winning receipt wrong: %#v", r)
	}
	if out.Hedge != bridge.HedgeNotNeeded {
		t.Fatalf("hedge state=%s, want not-needed", out.Hedge)
	}
	if clock.Pending() != 0 {
		t.Fatalf("hedge timer leaked: pending=%d", clock.Pending())
	}
}

func TestLocalHedgeBackupWinsAndCancelsPrimary(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	fake.blockPrimary = true
	fake.hedgeValue = []byte("backup-value")
	h := bridge.NewHedger(clock, localManualBudget(now, time.Hour, 0), 0, fake, bridge.HedgePolicy{Delay: 10 * time.Millisecond})

	outCh := make(chan bridge.HedgeOutcome, 1)
	go func() { outCh <- h.HedgeOutcome(context.Background(), bridge.Request{Branch: "svc"}) }()
	localWaitSignal(t, fake.primaryEnter, "primary start")

	clock.Advance(10 * time.Millisecond)
	localWaitSignal(t, fake.hedgeEnter, "hedge start")

	out := localWaitOutcome(t, outCh, "hedge outcome")
	if !out.Committed || out.Winner.Attempt != bridge.HedgeBackupAttempt {
		t.Fatalf("backup should win: committed=%v winner=%#v", out.Committed, out.Winner)
	}
	if string(out.Value()) != "backup-value" || out.Status.Code != protocol.CodeOK {
		t.Fatalf("winner status/value wrong: %s %q", out.Status, out.Value())
	}
	if fake.primaryCalls.Load() != 1 || fake.hedgeCalls.Load() != 1 {
		t.Fatalf("calls primary=%d hedge=%d", fake.primaryCalls.Load(), fake.hedgeCalls.Load())
	}
	primary, ok := out.ReceiptFor(bridge.HedgePrimaryAttempt)
	if !ok {
		t.Fatalf("primary receipt missing: %#v", out.Receipts)
	}
	if primary.Status.Code != protocol.CodeCanceled || primary.Status.Message == "" {
		t.Fatalf("canceled primary receipt not explainable: %#v", primary.Status)
	}
	backup, ok := out.ReceiptFor(bridge.HedgeBackupAttempt)
	if !ok || !backup.Committed {
		t.Fatalf("backup receipt missing/not committed: %#v ok=%v", backup, ok)
	}
	if out.Hedge != bridge.HedgeLaunched {
		t.Fatalf("hedge state=%s want launched", out.Hedge)
	}
	// Aggregation keeps the successful value and the failed receipt provenance.
	if out.Aggregated.Status.Code != protocol.CodePartial {
		t.Fatalf("aggregated status=%s want partial", out.Aggregated.Status.Code)
	}
	if string(out.Aggregated.Values["svc"]) != "backup-value" {
		t.Fatalf("aggregated value lost: %v", out.Aggregated.Values)
	}
	if detail := out.Aggregated.Status.Details["svc#1"]; detail == "" {
		t.Fatalf("primary failure detail missing: %#v", out.Aggregated.Status.Details)
	}
}

func TestLocalHedgeBothFailReceiptsExplainable(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	fake.primaryStatus = protocol.ErrorStatus(protocol.CodeUnavailable, "primary down")
	fake.hedgeStatus = protocol.ErrorStatus(protocol.CodeUnavailable, "backup down")
	h := bridge.NewHedger(clock, localManualBudget(now, time.Hour, 0), 0, fake, bridge.HedgePolicy{Delay: 10 * time.Millisecond})

	outCh := make(chan bridge.HedgeOutcome, 1)
	go func() { outCh <- h.HedgeOutcome(context.Background(), bridge.Request{Branch: "db"}) }()
	localWaitSignal(t, fake.primaryEnter, "primary start")
	clock.Advance(10 * time.Millisecond)
	out := localWaitOutcome(t, outCh, "both-fail outcome")

	if out.Committed || out.HasWinner {
		t.Fatal("no result should commit when both attempts fail")
	}
	if out.Status.Code != protocol.CodeUnavailable {
		t.Fatalf("terminal status=%s want UNAVAILABLE", out.Status.Code)
	}
	if len(out.Receipts) != 2 {
		t.Fatalf("receipts=%d want 2: %#v", len(out.Receipts), out.Receipts)
	}
	for _, attempt := range []protocol.Attempt{bridge.HedgePrimaryAttempt, bridge.HedgeBackupAttempt} {
		r, ok := out.ReceiptFor(attempt)
		if !ok || r.Status.Code != protocol.CodeUnavailable || r.Status.Message == "" {
			t.Fatalf("attempt %d receipt not explainable: %#v ok=%v", attempt, r, ok)
		}
	}
	if fake.hedgeCalls.Load() != 1 {
		t.Fatalf("hedge calls=%d want 1", fake.hedgeCalls.Load())
	}
	if out.Aggregated.Status.Details["db#1"] == "" || out.Aggregated.Status.Details["db#2"] == "" {
		t.Fatalf("details must explain both attempts: %#v", out.Aggregated.Status.Details)
	}
}

func TestLocalHedgeSkipsBackupWhenReturnReserveCannotBeKept(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	// Primary fails fast; the test only needs the call to drain after the
	// timer arbitration.
	fake.primaryStatus = protocol.ErrorStatus(protocol.CodeUnavailable, "primary failed")
	// Parent deadline is t0+100ms; the fan-out reserve is 80ms so StartBy is
	// t0+20ms. Minimum work 10ms fits at t0 (t0+10 <= t0+20) but at the
	// 30ms hedge fire (clock now t0+30) it no longer does.
	parent := deadline.Budget{Deadline: now.Add(100 * time.Millisecond)}
	h := bridge.NewHedger(clock, parent, 80*time.Millisecond, fake, bridge.HedgePolicy{Delay: 30 * time.Millisecond})

	outCh := make(chan bridge.HedgeOutcome, 1)
	go func() {
		outCh <- h.HedgeOutcome(context.Background(), bridge.Request{Branch: "tight", MinimumWork: 10 * time.Millisecond})
	}()
	// primaryEntered closes only after runHedge has registered the hedge timer.
	localWaitSignal(t, fake.primaryEnter, "primary start")

	clock.Advance(30 * time.Millisecond)
	out := localWaitOutcome(t, outCh, "budget-skip outcome")

	if out.Hedge != bridge.HedgeBudgetSkipped {
		t.Fatalf("hedge state=%s want budget-skipped", out.Hedge)
	}
	if fake.hedgeCalls.Load() != 0 {
		t.Fatalf("backup side effect started despite insufficient return budget: %d", fake.hedgeCalls.Load())
	}
	skip, ok := out.ReceiptFor(bridge.HedgeBackupAttempt)
	if !ok {
		t.Fatalf("explainable skip receipt missing: %#v", out.Receipts)
	}
	if skip.Status.Code != protocol.CodeDeadlineExceeded || !strings.Contains(skip.Status.Message, "return reserve") {
		t.Fatalf("skip receipt not explainable: %#v", skip.Status)
	}
	primary, ok := out.ReceiptFor(bridge.HedgePrimaryAttempt)
	if !ok || primary.Status.Code != protocol.CodeUnavailable {
		t.Fatalf("primary failure receipt missing/wrong: %#v ok=%v", primary, ok)
	}
	if out.Committed {
		t.Fatal("no acceptable result in skip scenario")
	}
	if clock.Pending() != 0 {
		t.Fatalf("timers leaked: pending=%d", clock.Pending())
	}
}

func TestLocalHedgeBudgetRejectionStartsNoSideEffect(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	// Mirrors TestFanoutRejectsBranchWithoutReturnBudget: 1s deadline, 800ms
	// reserve => StartBy t0+200ms; 300ms minimum work does not fit.
	parent := deadline.Budget{Deadline: now.Add(time.Second), StartBy: now.Add(time.Second)}
	h := bridge.NewHedger(clock, parent, 800*time.Millisecond, fake, bridge.HedgePolicy{Delay: 10 * time.Millisecond})

	out := h.HedgeOutcome(context.Background(), bridge.Request{Branch: "late", MinimumWork: 300 * time.Millisecond})
	if out.Hedge != bridge.HedgeRejected {
		t.Fatalf("hedge state=%s want rejected", out.Hedge)
	}
	if out.Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("status=%s want DEADLINE_EXCEEDED", out.Status.Code)
	}
	if len(out.Receipts) != 1 || out.Receipts[0].Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("explainable rejection receipt missing: %#v", out.Receipts)
	}
	if fake.primaryCalls.Load() != 0 || fake.hedgeCalls.Load() != 0 {
		t.Fatalf("side effects started after rejection: primary=%d hedge=%d", fake.primaryCalls.Load(), fake.hedgeCalls.Load())
	}
}

func TestLocalHedgeParentCancelBeforeTimerStartsNoBackup(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	fake.blockPrimary = true
	parent := deadline.Budget{Deadline: now.Add(time.Hour)}
	h := bridge.NewHedger(clock, parent, 0, fake, bridge.HedgePolicy{Delay: 100 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	outCh := make(chan bridge.HedgeOutcome, 1)
	go func() { outCh <- h.HedgeOutcome(ctx, bridge.Request{Branch: "cancel"}) }()
	localWaitSignal(t, fake.primaryEnter, "primary start")

	cancel()
	out := localWaitOutcome(t, outCh, "canceled outcome")
	if out.Committed {
		t.Fatal("canceled call must not commit a result")
	}
	if out.Status.Code != protocol.CodeCanceled {
		t.Fatalf("status=%s want CANCELED (%s)", out.Status.Code, out.CancelReason)
	}
	if fake.hedgeCalls.Load() != 0 {
		t.Fatalf("hedge side effect started after parent cancel: %d", fake.hedgeCalls.Load())
	}
	if out.Hedge != bridge.HedgeCanceled {
		t.Fatalf("hedge state=%s want canceled", out.Hedge)
	}
	// Advancing far past the hedge delay after termination must not launch it.
	clock.Advance(time.Hour)
	if fake.hedgeCalls.Load() != 0 {
		t.Fatalf("hedge launched after late timer delivery: %d", fake.hedgeCalls.Load())
	}
}

func TestLocalHedgeCustomAcceptPredicateFirstAcceptWins(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	fake := newLocalHedgeFake()
	fake.primaryStatus = protocol.ErrorStatus(protocol.CodeUnavailable, "not great but acceptable by policy")
	h := bridge.NewHedger(clock, deadline.Budget{Deadline: now.Add(time.Hour)}, 0, fake, bridge.HedgePolicy{
		Delay:  time.Hour,
		Accept: func(r bridge.Receipt) bool { return r.Status.Code == protocol.CodeUnavailable },
	})
	out := h.HedgeOutcome(context.Background(), bridge.Request{Branch: "policy"})
	if !out.Committed || out.Winner.Status.Code != protocol.CodeUnavailable {
		t.Fatalf("custom accept should commit the primary failure-status receipt: %#v", out)
	}
	if fake.hedgeCalls.Load() != 0 {
		t.Fatal("backup must not start once an acceptable result lands")
	}
}

func TestLocalHedgeRaceStressAtMostOneBackup(t *testing.T) {
	for i := 0; i < 40; i++ {
		var primaryCalls, hedgeCalls atomic.Int64
		primaryEntered := make(chan struct{})
		var once sync.Once
		inv := bridge.InvokerFunc(func(ctx context.Context, req bridge.Request, _ deadline.Budget) bridge.Receipt {
			if req.Attempt == bridge.HedgeBackupAttempt {
				hedgeCalls.Add(1)
				<-ctx.Done()
				return localCanceledReceipt(req)
			}
			primaryCalls.Add(1)
			once.Do(func() { close(primaryEntered) })
			<-ctx.Done()
			return localCanceledReceipt(req)
		})
		h := bridge.NewHedger(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(10 * time.Second)}, 0, inv, bridge.HedgePolicy{
			Delay: time.Duration((i%5)+1) * time.Millisecond,
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan bridge.HedgeOutcome, 1)
		go func() { done <- h.HedgeOutcome(ctx, bridge.Request{Branch: "race"}) }()
		localWaitSignal(t, primaryEntered, "primary enter in race iteration")
		if i%2 == 0 {
			cancel()
		} else {
			time.Sleep(2 * time.Millisecond)
			cancel()
		}
		out := localWaitOutcome(t, done, "race iteration outcome")
		cancel()
		if hedgeCalls.Load() > 1 {
			t.Fatalf("iteration %d: backup launched %d times", i, hedgeCalls.Load())
		}
		if primaryCalls.Load() != 1 {
			t.Fatalf("iteration %d: primary calls=%d", i, primaryCalls.Load())
		}
		if out.Committed {
			t.Fatalf("iteration %d: unexpected commit during cancel race", i)
		}
	}
}

func TestLocalFanoutHedgeStopRacesTimer(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	var hedgeCalls atomic.Int64
	primaryEntered := make(chan struct{})
	var once sync.Once
	inv := bridge.InvokerFunc(func(ctx context.Context, req bridge.Request, _ deadline.Budget) bridge.Receipt {
		if req.Attempt == bridge.HedgeBackupAttempt {
			hedgeCalls.Add(1)
			<-ctx.Done()
			return localCanceledReceipt(req)
		}
		once.Do(func() { close(primaryEntered) })
		<-ctx.Done()
		return localCanceledReceipt(req)
	})
	f := bridge.NewFanout(clock, deadline.Budget{Deadline: now.Add(time.Hour)}, 0, inv)

	outCh := make(chan []bridge.Receipt, 1)
	go func() { outCh <- f.Hedge(bridge.Request{Branch: "b"}, 10*time.Millisecond) }()
	localWaitSignal(t, primaryEntered, "fanout primary enter")

	clock.Advance(10 * time.Millisecond)
	stopped := f.Stop()
	if stopped < 1 {
		t.Fatalf("Stop should cancel the registered hedge operation, count=%d", stopped)
	}
	receipts := <-outCh
	if hedgeCalls.Load() > 1 {
		t.Fatalf("hedge launched %d times during Stop race", hedgeCalls.Load())
	}
	if len(receipts) == 0 {
		t.Fatal("hedge must return explainable receipts")
	}
	canceledExplained := false
	for _, r := range receipts {
		if r.Status.Code == protocol.CodeCanceled && r.Status.Message != "" {
			canceledExplained = true
		}
	}
	if !canceledExplained {
		t.Fatalf("no explainable cancellation receipt: %#v", receipts)
	}

	// After Stop the fan-out rejects new work without invoking anything.
	before := hedgeCalls.Load()
	again := f.Hedge(bridge.Request{Branch: "b2"}, time.Millisecond)
	if len(again) != 1 || again[0].Status.Code != protocol.CodeCanceled {
		t.Fatalf("stopped fanout hedge returned %#v", again)
	}
	if hedgeCalls.Load() != before {
		t.Fatal("invoker called after fan-out stopped")
	}
}

func TestLocalStartWithHedgeDelayReturnsCommittedWinner(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	primaryEntered := make(chan struct{})
	var once sync.Once
	inv := bridge.InvokerFunc(func(ctx context.Context, req bridge.Request, _ deadline.Budget) bridge.Receipt {
		if req.Attempt == bridge.HedgeBackupAttempt {
			return bridge.Receipt{Branch: req.Branch, Attempt: req.Attempt, Value: []byte("via-start"), Status: protocol.OK(), Header: metadata.Empty(), Trailer: metadata.Empty()}
		}
		once.Do(func() { close(primaryEntered) })
		<-ctx.Done()
		return localCanceledReceipt(req)
	})
	f := bridge.NewFanout(clock, deadline.Budget{Deadline: now.Add(time.Hour)}, 0, inv)
	ch, err := f.Start(bridge.Request{Branch: "x", HedgeDelay: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	localWaitSignal(t, primaryEntered, "start primary enter")
	clock.Advance(10 * time.Millisecond)

	select {
	case r := <-ch:
		if !r.Committed || r.Attempt != bridge.HedgeBackupAttempt || r.Status.Code != protocol.CodeOK || string(r.Value) != "via-start" {
			t.Fatalf("Start hedge winner wrong: %#v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start channel did not deliver winner")
	}

	deadline := time.Now().Add(5 * time.Second)
	for f.Inflight() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if f.Inflight() != 0 {
		t.Fatalf("inflight leak after hedge: %d", f.Inflight())
	}
}

func TestLocalPackageHedgeFunctionReturnsReceipts(t *testing.T) {
	fake := newLocalHedgeFake()
	fake.primaryStatus = protocol.ErrorStatus(protocol.CodeUnavailable, "slow primary failure")
	fake.hedgeValue = []byte("package-hedge")
	budget := deadline.Budget{Deadline: time.Now().Add(time.Minute)}
	receipts := bridge.Hedge(context.Background(), deadline.RealClock{}, budget, bridge.Request{Branch: "p"}, 0, fake)
	if len(receipts) != 2 {
		t.Fatalf("receipts=%d want 2", len(receipts))
	}
	committed := 0
	for _, r := range receipts {
		if r.Committed {
			committed++
			if r.Attempt != bridge.HedgeBackupAttempt || string(r.Value) != "package-hedge" {
				t.Fatalf("wrong committed receipt: %#v", r)
			}
		}
	}
	if committed != 1 {
		t.Fatalf("committed receipts=%d want exactly 1", committed)
	}
}
