package bridge

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

// Hedge attempt numbering is 1-based, matching RetryingInvoker's attempt
// convention so receipts label and sort deterministically.
const (
	HedgePrimaryAttempt protocol.Attempt = 1
	HedgeBackupAttempt  protocol.Attempt = 2
)

// HedgePolicy tunes one budget-constrained hedge: the primary attempt runs
// alone for Delay; if no acceptable result has landed by then, exactly one
// backup attempt is started. Both attempts share the same parent Budget.
type HedgePolicy struct {
	// Delay is the grace period the primary gets before the backup is armed.
	// A non-positive delay arms the hedge immediately.
	Delay time.Duration
	// Accept classifies a receipt as an acceptable business result. The
	// first acceptable receipt wins and is the only receipt with Committed
	// set. When nil, only successful receipts are acceptable.
	Accept func(Receipt) bool
}

// DefaultHedgePolicy is used by callers that only need the default success
// predicate and a conventional hedge threshold.
func DefaultHedgePolicy() HedgePolicy {
	return HedgePolicy{
		Delay:  250 * time.Millisecond,
		Accept: func(r Receipt) bool { return r.Success() },
	}
}

// HedgeConfig is an alias for HedgePolicy for callers that prefer the
// "config" naming used by construction sites.
type HedgeConfig = HedgePolicy

// HedgeResult is an alias for HedgeOutcome, the rich result of a hedged call.
type HedgeResult = HedgeOutcome

// HedgingInvoker is an alias for HedgedInvoker.
type HedgingInvoker = HedgedInvoker

func (p HedgePolicy) accept() func(Receipt) bool {
	if p.Accept != nil {
		return p.Accept
	}
	return func(r Receipt) bool { return r.Success() }
}

// HedgeState records how the single backup attempt was treated.
type HedgeState uint8

const (
	// HedgePending means the hedge timer is still armed and no backup exists.
	HedgePending HedgeState = iota
	// HedgeLaunched means the backup side effect started exactly once.
	HedgeLaunched
	// HedgeBudgetSkipped means the timer fired but the shared budget could
	// not fit the backup's minimum work while preserving the return reserve.
	HedgeBudgetSkipped
	// HedgeRejected means the shared child budget could not be computed for
	// the call at all, so neither attempt started.
	HedgeRejected
	// HedgeCanceled means parent/budget cancellation won the timer race
	// before the backup side effect started.
	HedgeCanceled
	// HedgeNotNeeded means an acceptable primary result won before the
	// hedge timer elapsed; the timer was disarmed.
	HedgeNotNeeded
)

func (s HedgeState) String() string {
	switch s {
	case HedgeLaunched:
		return "launched"
	case HedgeBudgetSkipped:
		return "budget-skipped"
	case HedgeRejected:
		return "rejected"
	case HedgeCanceled:
		return "canceled"
	case HedgeNotNeeded:
		return "not-needed"
	default:
		return "pending"
	}
}

// HedgeOutcome is the complete, explainable result of one hedged call.
// Receipts keeps every attempt's receipt in completion order; the winning
// receipt is also exposed via Winner with Committed set. Aggregated is the
// stable Aggregate view (sorted receipts, merged metadata, failure details).
type HedgeOutcome struct {
	Branch       string
	Receipts     []Receipt
	Winner       Receipt
	HasWinner    bool
	Committed    bool
	Status       protocol.Status
	Aggregated   Result
	Hedge        HedgeState
	HedgeDelay   time.Duration
	StartedAt    time.Time
	FinishedAt   time.Time
	CancelReason string
}

// Success reports whether an acceptable result was committed.
func (o HedgeOutcome) Success() bool { return o.HasWinner && o.Winner.Success() }

// Value returns the committed business payload, or nil when no result won.
func (o HedgeOutcome) Value() []byte {
	if !o.HasWinner {
		return nil
	}
	return append([]byte(nil), o.Winner.Value...)
}

// ReceiptFor returns the receipt of the given attempt number.
func (o HedgeOutcome) ReceiptFor(attempt protocol.Attempt) (Receipt, bool) {
	for _, r := range o.Receipts {
		if r.Attempt == attempt {
			return r, true
		}
	}
	return Receipt{}, false
}

// OrderedReceipts returns a copy of the receipts sorted by attempt number,
// stable for ties. It does not mutate the completion-order slice.
func (o HedgeOutcome) OrderedReceipts() []Receipt {
	out := append([]Receipt(nil), o.Receipts...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Attempt < out[j].Attempt })
	return out
}

// hedgeArmPhase is the private arbitration state of the hedge timer.
type hedgeArmPhase uint8

const (
	armPending hedgeArmPhase = iota
	armLaunched
	armSkipped
	armCanceled
)

// hedgeArm serializes the single decision to start the backup attempt between
// the hedge timer and parent/budget cancellation. Every transition out of
// armPending happens under mu and at most once; only armLaunched permits the
// backup side effect. This is the mutex-linearized point of the race called
// out in the task: a cancellation that acquires the lock first makes a later
// timer fire observe armCanceled and start nothing.
type hedgeArm struct {
	mu    sync.Mutex
	phase hedgeArmPhase
	timer deadline.Timer
}

func newHedgeArm(clock deadline.Clock, delay time.Duration) *hedgeArm {
	if delay < 0 {
		delay = 0
	}
	return &hedgeArm{timer: clock.NewTimer(delay)}
}

// fire is called when the hedge timer elapses. It returns launch=true only
// when this call won the arbitration, the run context is still live and the
// shared budget still preserves the return reserve for minimum work.
func (a *hedgeArm) fire(now time.Time, budget deadline.Budget, minimumWork time.Duration, runCtx context.Context) (launch bool, skipReason string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.phase != armPending {
		return false, ""
	}
	if runCtx != nil && runCtx.Err() != nil {
		a.phase = armCanceled
		return false, ""
	}
	if !hedgeBudgetAllows(budget, now, minimumWork) {
		a.phase = armSkipped
		return false, "hedge not started: remaining budget cannot cover minimum work while preserving the return reserve"
	}
	a.phase = armLaunched
	return true, ""
}

// cancel arbitrates cancellation against the pending timer. It reports true
// when cancellation won the pending decision (the backup must not start).
// A cancel after launch is a no-op for the decision; the already-started
// attempt is canceled through its context.
func (a *hedgeArm) cancel() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.phase == armPending {
		a.phase = armCanceled
		if a.timer != nil {
			a.timer.Stop()
		}
		return true
	}
	return false
}

func (a *hedgeArm) phaseOf() hedgeArmPhase {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.phase
}

func (a *hedgeArm) stopTimer() {
	a.mu.Lock()
	if a.timer != nil {
		a.timer.Stop()
	}
	a.mu.Unlock()
}

// hedgeBudgetAllows mirrors deadline.Compute's feasibility rule for a backup
// launched at now against the SHARED budget: now+minimumWork must not pass
// Budget.StartBy, which is the deadline minus the return-trip reserve.
func hedgeBudgetAllows(budget deadline.Budget, now time.Time, minimumWork time.Duration) bool {
	if !budget.HasDeadline() {
		return true
	}
	startBy := budget.StartBy
	if startBy.IsZero() {
		startBy = budget.Deadline.Add(-budget.Reserve)
	}
	if minimumWork < 0 {
		minimumWork = 0
	}
	return !now.Add(minimumWork).After(startBy)
}

func primaryAttemptOf(base protocol.Attempt) protocol.Attempt {
	if base == 0 {
		return HedgePrimaryAttempt
	}
	return base
}

func backupAttemptOf(primary protocol.Attempt) protocol.Attempt {
	if primary == 0 {
		return HedgeBackupAttempt
	}
	return primary + 1
}

// Hedger runs one budget-constrained hedge for a Request. It is safe for
// concurrent use across different calls; a single Hedger may be shared by
// many goroutines because all per-call state lives in Hedge/HedgeOutcome.
type Hedger struct {
	clock   deadline.Clock
	parent  deadline.Budget
	reserve time.Duration
	invoker Invoker
	policy  HedgePolicy
}

// NewHedger builds a Hedger with the same dependency shape as NewFanout
// (clock, shared parent budget, return reserve, invoker) plus hedge policy.
func NewHedger(clock deadline.Clock, parent deadline.Budget, reserve time.Duration, invoker Invoker, policy HedgePolicy) *Hedger {
	if clock == nil {
		clock = deadline.RealClock{}
	}
	if invoker == nil {
		invoker = InvokerFunc(func(context.Context, Request, deadline.Budget) Receipt {
			return Receipt{Status: protocol.ErrorStatus(protocol.CodeInternal, "bridge: nil hedge invoker"), Header: metadata.Empty(), Trailer: metadata.Empty()}
		})
	}
	return &Hedger{clock: clock, parent: parent, reserve: reserve, invoker: invoker, policy: policy}
}

// NewHedge is an alias-style constructor for callers that prefer the verb as
// the type name. It returns a *Hedger.
func NewHedge(clock deadline.Clock, parent deadline.Budget, reserve time.Duration, invoker Invoker, policy HedgePolicy) *Hedger {
	return NewHedger(clock, parent, reserve, invoker, policy)
}

// Policy returns the configured default policy.
func (h *Hedger) Policy() HedgePolicy { return h.policy }

// Hedge runs the hedged call with the Hedger's default policy and returns all
// receipts in completion order. Exactly one receipt (the first acceptable
// result) has Committed set; the loser is canceled and keeps an explainable
// receipt.
func (h *Hedger) Hedge(ctx context.Context, request Request) []Receipt {
	return h.HedgeOutcome(ctx, request).Receipts
}

// Run is an alias for Hedge, for callers that prefer the verb Run.
func (h *Hedger) Run(ctx context.Context, request Request) []Receipt {
	return h.Hedge(ctx, request)
}

// Invoke adapts Hedger to the Invoker interface: it runs the hedged call
// with the Hedger's configured parent budget/reserve and returns the single
// committed winner receipt (or the primary's explainable failure when no
// result was acceptable). Use HedgeOutcome/Hedge to retain every receipt.
func (h *Hedger) Invoke(ctx context.Context, request Request, _ deadline.Budget) Receipt {
	out := h.HedgeOutcome(ctx, request)
	if out.HasWinner {
		return out.Winner.Clone()
	}
	for _, r := range out.Receipts {
		if r.Attempt == HedgePrimaryAttempt {
			return r.Clone()
		}
	}
	if len(out.Receipts) > 0 {
		return out.Receipts[0].Clone()
	}
	return Receipt{Branch: request.Branch, Attempt: primaryAttemptOf(request.Attempt), Status: out.Status.Clone(), Header: metadata.Empty(), Trailer: metadata.Empty()}
}

// HedgeResult runs the hedge and returns the stable aggregated Result (sorted
// receipts, merged metadata and per-attempt failure details).
func (h *Hedger) HedgeResult(ctx context.Context, request Request) Result {
	return h.HedgeOutcome(ctx, request).Aggregated
}

// HedgeWith runs the hedged call with a per-call policy override.
func (h *Hedger) HedgeWith(ctx context.Context, request Request, policy HedgePolicy) []Receipt {
	return h.HedgeOutcomeWith(ctx, request, policy).Receipts
}

// HedgeOutcome runs the hedged call and returns the rich outcome, including
// the committed winner, the precise terminal status and the aggregated view.
func (h *Hedger) HedgeOutcome(ctx context.Context, request Request) HedgeOutcome {
	return h.HedgeOutcomeWith(ctx, request, h.policy)
}

// HedgeOutcomeWith is the policy-override form of HedgeOutcome.
func (h *Hedger) HedgeOutcomeWith(ctx context.Context, request Request, policy HedgePolicy) HedgeOutcome {
	if ctx == nil {
		ctx = context.Background()
	}
	now := h.clock.Now()
	// Both attempts share this one derived budget: the earliest of parent
	// deadline / request timeout is chosen and the return reserve is folded
	// into StartBy exactly as Fanout.Start does.
	budget, err := deadline.Child(h.parent, now, request.Timeout, h.reserve, request.MinimumWork)
	if err != nil {
		at := h.clock.Now()
		receipt := Receipt{
			Branch:    request.Branch,
			Attempt:   primaryAttemptOf(request.Attempt),
			Started:   now,
			Finished:  at,
			Status:    protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "hedge rejected before start: "+err.Error()),
			Header:    metadata.Empty(),
			Trailer:   metadata.Empty(),
			Committed: false,
		}
		return HedgeOutcome{
			Branch:       request.Branch,
			Receipts:     []Receipt{receipt},
			Status:       receipt.Status.Clone(),
			Aggregated:   Aggregate([]Receipt{receipt}),
			Hedge:        HedgeRejected,
			HedgeDelay:   policy.Delay,
			StartedAt:    now,
			FinishedAt:   at,
			CancelReason: err.Error(),
		}
	}
	return runHedge(ctx, h.clock, budget, request, policy, h.invoker)
}

// Hedge is the package-level convenience entry point: run one primary plus
// at most one backup under an already-computed shared budget (typically from
// deadline.Child) and return all receipts in completion order.
func Hedge(ctx context.Context, clock deadline.Clock, budget deadline.Budget, request Request, delay time.Duration, invoker Invoker) []Receipt {
	return RunHedge(ctx, clock, budget, request, HedgePolicy{Delay: delay}, invoker).Receipts
}

// RunHedge is the package-level rich entry point: it returns the full
// HedgeOutcome for one budget-constrained hedge under a shared budget.
func RunHedge(ctx context.Context, clock deadline.Clock, budget deadline.Budget, request Request, policy HedgePolicy, invoker Invoker) HedgeOutcome {
	if clock == nil {
		clock = deadline.RealClock{}
	}
	if invoker == nil {
		invoker = InvokerFunc(func(context.Context, Request, deadline.Budget) Receipt {
			return Receipt{Status: protocol.ErrorStatus(protocol.CodeInternal, "bridge: nil hedge invoker"), Header: metadata.Empty(), Trailer: metadata.Empty()}
		})
	}
	return runHedge(ctx, clock, budget, request, policy, invoker)
}

// HedgedInvoker adapts the hedge orchestrator to the Invoker interface for
// composition with Fanout.Start and RetryingInvoker. It returns the first
// acceptable (committed) receipt; the full explainable receipt set is
// available through Hedger/HedgeOutcome.
type HedgedInvoker struct {
	Clock  deadline.Clock
	Delay  time.Duration
	Accept func(Receipt) bool
	Base   Invoker
}

// Invoke implements Invoker. The passed budget is shared verbatim by the
// primary and backup attempts (Fanout.Start already derived it with reserve).
func (h HedgedInvoker) Invoke(ctx context.Context, request Request, budget deadline.Budget) Receipt {
	clock := h.Clock
	if clock == nil {
		clock = deadline.RealClock{}
	}
	base := h.Base
	if base == nil {
		base = InvokerFunc(func(context.Context, Request, deadline.Budget) Receipt {
			return Receipt{Status: protocol.ErrorStatus(protocol.CodeInternal, "bridge: nil hedged base invoker"), Header: metadata.Empty(), Trailer: metadata.Empty()}
		})
	}
	out := runHedge(ctx, clock, budget, request, HedgePolicy{Delay: h.Delay, Accept: h.Accept}, base)
	if out.HasWinner {
		return out.Winner.Clone()
	}
	for _, r := range out.Receipts {
		if r.Attempt == HedgePrimaryAttempt {
			return r.Clone()
		}
	}
	if len(out.Receipts) > 0 {
		return out.Receipts[0].Clone()
	}
	return Receipt{Branch: request.Branch, Attempt: primaryAttemptOf(request.Attempt), Status: out.Status.Clone(), Header: metadata.Empty(), Trailer: metadata.Empty()}
}

// runHedge is the shared state machine. It runs the primary immediately,
// arms one hedge timer, and linearizes the timer-vs-cancellation launch
// decision through hedgeArm.
func runHedge(parent context.Context, clock deadline.Clock, budget deadline.Budget, request Request, policy HedgePolicy, invoker Invoker) HedgeOutcome {
	if parent == nil {
		parent = context.Background()
	}
	accept := policy.accept()
	delay := policy.Delay
	if request.HedgeDelay > 0 {
		// A per-request delay (e.g. set on a Fanout Request) wins over the
		// policy default while leaving the policy predicate intact.
		delay = request.HedgeDelay
	}

	startedAt := clock.Now()
	out := HedgeOutcome{Branch: request.Branch, HedgeDelay: delay, StartedAt: startedAt, Hedge: HedgePending}

	// runCtx is canceled by parent cancellation or the shared budget deadline.
	// Every attempt context derives from it, so cancellation reaches both.
	runCtx, cancelRun := context.WithCancel(parent)
	defer cancelRun()

	var deadlineTimer deadline.Timer
	deadlineC := (<-chan time.Time)(nil)
	deadlineHit := make(chan struct{}, 1)
	if budget.HasDeadline() {
		d := budget.Deadline.Sub(clock.Now())
		if d < 0 {
			d = 0
		}
		deadlineTimer = clock.NewTimer(d)
		deadlineC = deadlineTimer.C()
		defer deadlineTimer.Stop()
		go func() {
			select {
			case <-deadlineC:
				select {
				case deadlineHit <- struct{}{}:
				default:
				}
				cancelRun()
			case <-runCtx.Done():
			}
		}()
	}

	arm := newHedgeArm(clock, delay)
	defer arm.stopTimer()

	// The cancellation watcher is the second party in the launch race: as
	// soon as runCtx is done it arbitrates the arm under the same mutex the
	// timer path uses. The coordinator's select does not need to win the
	// scheduling lottery for the safety invariant to hold.
	armStopped := make(chan struct{})
	go func() {
		select {
		case <-runCtx.Done():
			arm.cancel()
		case <-armStopped:
		}
	}()
	defer close(armStopped)

	// One shared settlement channel preserves true completion order across
	// the two attempt goroutines; the buffer lets finished attempts send even
	// while the coordinator is draining cancellation.
	settled := make(chan Receipt, 2)

	primaryReq := request
	primaryReq.Attempt = primaryAttemptOf(request.Attempt)
	primaryCtx, cancelPrimary := context.WithCancel(runCtx)
	defer cancelPrimary()
	go invokeHedgeAttempt(clock, invoker, primaryCtx, primaryReq, budget, settled)

	var (
		hedgeCtx    context.Context
		cancelHedge context.CancelFunc
		hedgeReq    Request
		hedgeState  = HedgePending
	)

	receipts := make([]Receipt, 0, 2)
	var winner *Receipt
	outstanding := 1 // primary attempt in flight

	finish := func(aborted bool, cancelReason string) HedgeOutcome {
		finishedAt := clock.Now()
		result := out
		result.Receipts = receipts
		result.FinishedAt = finishedAt
		result.Hedge = hedgeState
		result.CancelReason = cancelReason
		if winner != nil {
			w := winner.Clone()
			w.Committed = true
			result.Winner = w
			result.HasWinner = true
			result.Committed = true
			result.Status = w.Status.Clone()
		} else {
			result.Status = hedgeFailureStatus(receipts, parent, runCtx, budget, clock.Now(), aborted, deadlineHit)
		}
		result.Aggregated = Aggregate(receipts)
		return result
	}

	for {
		// A winner plus full drain means the call is complete and the loser
		// receipt has been retained for explanation.
		if winner != nil && outstanding == 0 {
			return finish(false, "")
		}
		// No winner and the arm can no longer produce a backup.
		if winner == nil && outstanding == 0 && arm.phaseOf() != armPending {
			return finish(false, "")
		}

		select {
		case r := <-settled:
			outstanding--
			r = normalizeHedgeReceipt(r, request.Branch, primaryReq.Attempt)
			if winner == nil && accept(r) {
				r.Committed = true
				w := r.Clone()
				winner = &w
				// First acceptable result commits; cancel the other attempt.
				if r.Attempt == backupAttemptOf(primaryReq.Attempt) {
					// Backup won: cancel the still-running primary.
					cancelPrimary()
				} else {
					// Primary won: disarm the timer and cancel a launched backup.
					// arm.cancel reports whether the timer was still pending;
					// a prior skip/launch decision keeps its recorded state.
					if arm.cancel() {
						hedgeState = HedgeNotNeeded
					}
					if cancelHedge != nil {
						cancelHedge()
					}
				}
			}
			receipts = append(receipts, r)

		case <-arm.timer.C():
			launch, skipReason := arm.fire(clock.Now(), budget, request.MinimumWork, runCtx)
			switch {
			case launch:
				hedgeState = HedgeLaunched
				hedgeReq = request
				hedgeReq.Attempt = backupAttemptOf(primaryReq.Attempt)
				var hcancel context.CancelFunc
				hedgeCtx, hcancel = context.WithCancel(runCtx)
				cancelHedge = hcancel
				// Always release the hedge context when the call returns;
				// winner/abort paths also call cancelHedge early.
				defer hcancel()
				outstanding++
				go invokeHedgeAttempt(clock, invoker, hedgeCtx, hedgeReq, budget, settled)
			case skipReason != "":
				hedgeState = HedgeBudgetSkipped
				receipts = append(receipts, hedgeSkipReceipt(request, backupAttemptOf(primaryReq.Attempt), clock.Now(), skipReason))
			}
			// When fire returns false with no reason the arm was already
			// arbitrated to canceled by the cancellation watcher: no side
			// effect is started and the runCtx.Done branch finishes the call.

		case <-runCtx.Done():
			reason := hedgeCancelReason(parent, runCtx, budget, clock.Now(), deadlineHit)
			// Synchronously arbitrate the arm too, so this coordinator path
			// and the watcher agree; the mutex makes the decision idempotent.
			arm.cancel()
			if hedgeState == HedgePending {
				hedgeState = HedgeCanceled
			}
			cancelPrimary()
			if cancelHedge != nil {
				cancelHedge()
			}
			// Drain every started attempt so its receipt stays explainable.
			for outstanding > 0 {
				r := <-settled
				outstanding--
				r = normalizeHedgeReceipt(r, request.Branch, primaryReq.Attempt)
				if winner == nil && accept(r) {
					r.Committed = true
					w := r.Clone()
					winner = &w
					cancelPrimary()
					if cancelHedge != nil {
						cancelHedge()
					}
				}
				receipts = append(receipts, r)
			}
			return finish(true, reason)
		}
	}
}

func invokeHedgeAttempt(clock deadline.Clock, invoker Invoker, ctx context.Context, request Request, budget deadline.Budget, ch chan<- Receipt) {
	started := clock.Now()
	r := invoker.Invoke(ctx, request, budget)
	finished := clock.Now()
	if r.Branch == "" {
		r.Branch = request.Branch
	}
	if r.Attempt == 0 {
		r.Attempt = request.Attempt
	}
	if r.Started.IsZero() {
		r.Started = started
	}
	if r.Finished.IsZero() {
		r.Finished = finished
	}
	ch <- r
}

func normalizeHedgeReceipt(r Receipt, branch string, primary protocol.Attempt) Receipt {
	if r.Branch == "" {
		r.Branch = branch
	}
	if r.Attempt == 0 {
		// The invoking wrapper already fills the request attempt; this is a
		// defensive default for receipts constructed outside the wrapper.
		r.Attempt = primary
	}
	return r
}

func hedgeSkipReceipt(request Request, attempt protocol.Attempt, at time.Time, reason string) Receipt {
	return Receipt{
		Branch:    request.Branch,
		Attempt:   attempt,
		Started:   at,
		Finished:  at,
		Status:    protocol.ErrorStatus(protocol.CodeDeadlineExceeded, reason),
		Header:    metadata.Empty(),
		Trailer:   metadata.Empty(),
		Committed: false,
	}
}

// hedgeCancelReason classifies why runCtx ended for the outcome explanation.
func hedgeCancelReason(parent, runCtx context.Context, budget deadline.Budget, now time.Time, deadlineHit <-chan struct{}) string {
	select {
	case <-deadlineHit:
		return "hedge budget deadline exceeded"
	default:
	}
	if budget.HasDeadline() && budget.Expired(now) {
		return "hedge budget deadline exceeded"
	}
	if parent != nil && parent.Err() != nil {
		if parent.Err() == context.DeadlineExceeded {
			return "parent deadline exceeded: " + parent.Err().Error()
		}
		return "parent cancellation: " + parent.Err().Error()
	}
	if runCtx.Err() != nil {
		return "hedge run canceled: " + runCtx.Err().Error()
	}
	return "hedge run canceled"
}

// hedgeFailureStatus picks the explainable terminal status when no receipt was
// acceptable. Cancellation/deadline of the run dominates; otherwise the
// primary attempt's own failure status is preserved (e.g. UNAVAILABLE).
func hedgeFailureStatus(receipts []Receipt, parent, runCtx context.Context, budget deadline.Budget, now time.Time, aborted bool, deadlineHit <-chan struct{}) protocol.Status {
	if aborted {
		reason := hedgeCancelReason(parent, runCtx, budget, now, deadlineHit)
		if strings.Contains(reason, "deadline") {
			return protocol.ErrorStatus(protocol.CodeDeadlineExceeded, reason)
		}
		return protocol.ErrorStatus(protocol.CodeCanceled, reason)
	}
	for _, r := range receipts {
		if r.Attempt == HedgePrimaryAttempt && !r.Success() {
			if r.Status.IsZero() {
				return protocol.ErrorStatus(protocol.CodeUnavailable, "primary attempt returned no status")
			}
			return r.Status.Clone()
		}
	}
	for _, r := range receipts {
		if !r.Success() {
			if r.Status.IsZero() {
				continue
			}
			return r.Status.Clone()
		}
	}
	return protocol.ErrorStatus(protocol.CodeUnavailable, "hedge produced no acceptable result")
}
