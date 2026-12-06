package bridge

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

func fs06OKReceipt(branch string, value string) Receipt {
	return Receipt{Branch: branch, Status: protocol.OK(), Value: []byte(value), Header: metadata.Empty(), Trailer: metadata.Empty()}
}

func fs06FailReceipt(branch string, code protocol.Code, msg string) Receipt {
	return Receipt{Branch: branch, Status: protocol.ErrorStatus(code, msg), Header: metadata.Empty(), Trailer: metadata.Empty()}
}

// fs06WaitSignal fails the test if sig does not close/settle within 2s.
func fs06WaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestRequireSuccessCountBoundary(t *testing.T) {
	receipts := []Receipt{
		fs06OKReceipt("a", "1"),
		fs06FailReceipt("b", protocol.CodeUnavailable, "down"),
		fs06OKReceipt("c", "3"),
	}
	tests := []struct {
		name string
		min  int
		want bool
		obs  string
	}{
		{"threshold two met", 2, true, "2"},
		{"threshold three unmet", 3, false, "2"},
		{"threshold zero vacuous", 0, true, "2"},
		{"negative normalized to zero", -1, true, "2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := RequireSuccessCount(tc.min)(receipts)
			if d.Met != tc.want {
				t.Fatalf("Met=%v want %v decision=%#v", d.Met, tc.want, d)
			}
			if d.Details["observed"] != tc.obs {
				t.Fatalf("observed=%q want %q", d.Details["observed"], tc.obs)
			}
			if d.Name != "require-success-count" {
				t.Fatalf("unexpected name %q", d.Name)
			}
		})
	}
}

func TestRequirePrimaryCanonicalAndMissing(t *testing.T) {
	// Same branch duplicated at attempt 0 (canceled) then attempt 1 (ok):
	// the canonical highest-attempt receipt wins.
	duped := []Receipt{
		{Branch: "main", Attempt: 0, Status: protocol.ErrorStatus(protocol.CodeCanceled, "context canceled")},
		{Branch: "main", Attempt: 1, Status: protocol.OK(), Value: []byte("main-value")},
		fs06OKReceipt("replica", "r"),
	}
	d := RequirePrimary("main")(duped)
	if !d.Met || d.Name != "require-primary" || d.Details["role"] != "primary" || d.Details["attempt"] != "1" {
		t.Fatalf("canonical primary decision=%#v", d)
	}

	missing := RequirePrimary("main")([]Receipt{fs06OKReceipt("a", "x")})
	if missing.Met || missing.Details["reason"] != "missing" {
		t.Fatalf("missing primary decision=%#v", missing)
	}

	failed := RequirePrimary("main")([]Receipt{fs06FailReceipt("main", protocol.CodeUnavailable, "boom")})
	if failed.Met || failed.Details["code"] != protocol.CodeUnavailable.String() {
		t.Fatalf("failed primary decision=%#v", failed)
	}

	canceled := RequireBranch("main")([]Receipt{fs06FailReceipt("main", protocol.CodeCanceled, "canceled")})
	if canceled.Met || canceled.Details["reason"] != "failed" {
		t.Fatalf("canceled branch decision=%#v", canceled)
	}
}

func TestHeadlineContractQuorumPlusPrimary(t *testing.T) {
	contract := QuorumWithPrimary(2, "main")

	// Contract met: two successes include the primary; one minority fails
	// late. All receipts and values must survive.
	met := []Receipt{
		fs06OKReceipt("main", "primary-value"),
		fs06OKReceipt("replica", "replica-value"),
		fs06FailReceipt("laggard", protocol.CodeUnavailable, "late failure"),
	}
	result := AggregateWith(met, contract)
	if result.Status.Code != protocol.CodeOK {
		t.Fatalf("met contract status=%s %s", result.Status.Code, result.Status.Message)
	}
	if !result.ContractMet() || result.Contract.Name != "all-of" {
		t.Fatalf("contract=%#v", result.Contract)
	}
	if len(result.Contract.Decision.Children) != 2 {
		t.Fatalf("want 2 composed clauses, got %d", len(result.Contract.Decision.Children))
	}
	if string(result.Values["main"]) != "primary-value" || string(result.Values["replica"]) != "replica-value" {
		t.Fatalf("success values lost: %#v", result.Values)
	}
	if len(result.Receipts) != 3 {
		t.Fatalf("receipts dropped: %d", len(result.Receipts))
	}
	if result.Factual.Code != protocol.CodePartial {
		t.Fatalf("raw factual status must remain PARTIAL, got %s", result.Factual.Code)
	}
	if result.Status.Code == protocol.CodePartial {
		t.Fatal("contract-met result must carry OK, not PARTIAL")
	}

	// Threshold unmet: only the primary succeeded. The outward status must
	// be a hard contract failure, NEVER CodePartial, while the factual
	// PARTIAL mix and every receipt/value are retained.
	unmetCount := []Receipt{
		fs06OKReceipt("main", "primary-only"),
		fs06FailReceipt("a", protocol.CodeUnavailable, "down-a"),
		fs06FailReceipt("b", protocol.CodeDeadlineExceeded, "slow-b"),
	}
	failed := AggregateWith(unmetCount, contract)
	if failed.Status.Code != protocol.CodeContractUnmet {
		t.Fatalf("want CONTRACT_UNMET, got %s (%s)", failed.Status.Code, failed.Status.Message)
	}
	if failed.Status.Code == protocol.CodePartial || failed.Status.Success() {
		t.Fatalf("threshold failure masquerades as success/partial: %#v", failed.Status)
	}
	if failed.Contract == nil || failed.Contract.Met {
		t.Fatalf("contract verdict must be failed: %#v", failed.Contract)
	}
	if failed.Factual.Code != protocol.CodePartial {
		t.Fatalf("factual should still record PARTIAL, got %s", failed.Factual.Code)
	}
	if string(failed.Values["main"]) != "primary-only" {
		t.Fatalf("successful primary value must be retained: %#v", failed.Values)
	}
	if len(failed.Receipts) != 3 {
		t.Fatalf("failure receipts must all be retained, got %d", len(failed.Receipts))
	}
	if failed.Status.Details["a"] == "" || failed.Status.Details["b"] == "" {
		t.Fatalf("failure receipts reasons missing from details: %#v", failed.Status.Details)
	}
	if failed.Status.Details["contract"] == "" {
		t.Fatalf("contract reason missing: %#v", failed.Status.Details)
	}
	// Stable ordering: branches sorted a, b, main.
	if failed.Receipts[0].Branch != "a" || failed.Receipts[1].Branch != "b" || failed.Receipts[2].Branch != "main" {
		t.Fatalf("unstable receipt order: %#v", failed.Receipts)
	}
}

func TestContractFailsWhenPrimaryMissingEvenWithQuorum(t *testing.T) {
	contract := AllOf(RequireSuccessCount(2), RequirePrimary("main"))
	receipts := []Receipt{
		fs06OKReceipt("a", "a"),
		fs06OKReceipt("b", "b"),
		fs06FailReceipt("main", protocol.CodeUnavailable, "primary down"),
	}
	result := AggregateWith(receipts, contract)
	if result.Status.Code != protocol.CodeContractUnmet {
		t.Fatalf("status=%s", result.Status.Code)
	}
	if result.Contract.Met {
		t.Fatal("contract should fail: primary failed despite quorum")
	}
	unmet := result.Contract.Decision.Unmet()
	if len(unmet) != 1 || unmet[0].Name != "require-primary" {
		t.Fatalf("want exactly require-primary unmet, got %#v", unmet)
	}
	if result.Factual.Code != protocol.CodePartial {
		t.Fatalf("factual=%s want PARTIAL", result.Factual.Code)
	}
}

func TestCombinatorsAnyNotAndNilClause(t *testing.T) {
	receipts := []Receipt{fs06OKReceipt("a", "1"), fs06FailReceipt("b", protocol.CodeUnavailable, "x")}

	if d := AnyOf(RequireSuccessCount(5), RequireSuccessCount(1))(receipts); !d.Met || d.Name != "any-of" || len(d.Children) != 2 {
		t.Fatalf("AnyOf decision=%#v", d)
	}
	if d := AnyOf(RequireSuccessCount(5), RequirePrimary("nope"))(receipts); d.Met {
		t.Fatalf("AnyOf should fail when no clause holds: %#v", d)
	}
	if d := Not(RequireSuccessCount(5))(receipts); !d.Met || len(d.Children) != 1 || d.Children[0].Met {
		t.Fatalf("Not decision=%#v", d)
	}
	if d := AllOf(nil, RequireSuccessCount(1))(receipts); d.Met {
		t.Fatalf("nil clause must fail AllOf: %#v", d)
	}
	if d := Not(nil)(receipts); d.Met {
		t.Fatal("Not(nil) must be a deterministic failure")
	}
	// Aliases are the same semantics.
	if !And(MinSuccesses(1), MustSucceed("a"))(receipts).Met {
		t.Fatal("And/MinSuccesses/MustSucceed aliases broken")
	}
	if !Or(RequireSuccessCount(9), RequireBranch("a"))(receipts).Met {
		t.Fatal("Or alias broken")
	}
}

func TestPolicyDecisionsAreDeterministic(t *testing.T) {
	receipts := []Receipt{
		fs06FailReceipt("z", protocol.CodeUnavailable, "z"),
		fs06OKReceipt("a", "a"),
		fs06FailReceipt("m", protocol.CodeCanceled, "m"),
	}
	policy := AllOf(RequireSuccessCount(2), RequirePrimary("a"))
	first := policy(receipts)
	second := policy(receipts)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("policy evaluation nondeterministic:\n%#v\n%#v", first, second)
	}
	// Re-running through AggregateWith twice yields identical status details.
	r1 := AggregateWith(receipts, policy)
	r2 := AggregateWith(receipts, policy)
	if !reflect.DeepEqual(r1.Status, r2.Status) {
		t.Fatalf("aggregate status nondeterministic:\n%#v\n%#v", r1.Status, r2.Status)
	}
}

func TestAggregateWithNilPolicyEqualsAggregate(t *testing.T) {
	receipts := []Receipt{fs06OKReceipt("a", "v"), fs06FailReceipt("b", protocol.CodeUnavailable, "d")}
	plain := Aggregate(receipts)
	withNil := AggregateWith(receipts, nil)
	if withNil.Contract != nil {
		t.Fatal("nil policy must not attach a contract")
	}
	if withNil.Status.Code != plain.Status.Code || !reflect.DeepEqual(withNil.Status.Details, plain.Status.Details) {
		t.Fatalf("nil policy changed status: %#v vs %#v", withNil.Status, plain.Status)
	}
	if len(withNil.Receipts) != len(plain.Receipts) {
		t.Fatal("receipt count mismatch")
	}
}

func TestAggregateCopiesReceiptValues(t *testing.T) {
	value := []byte("payload")
	receipts := []Receipt{{Branch: "a", Status: protocol.OK(), Value: value, Header: metadata.Empty(), Trailer: metadata.Empty()}}
	r := Aggregate(receipts)
	// Mutate the caller's backing array after aggregation.
	value[0] = 'X'
	if string(r.Values["a"]) != "payload" {
		t.Fatalf("Aggregate must copy values: got %q", r.Values["a"])
	}
	// Mutating the result must not touch the input receipt.
	r.Values["a"][0] = 'Y'
	if receipts[0].Value[0] != 'X' {
		t.Fatalf("result value aliases the input receipt: %q", receipts[0].Value)
	}
}

func TestEmptyBranchesHaveDeterministicResult(t *testing.T) {
	for _, policy := range []Policy{nil, RequireSuccessCount(0), QuorumWithPrimary(2, "main"), RequireAllSucceeded()} {
		result := AggregateWith(nil, policy)
		if result.Status.Code != protocol.CodeInvalidArgument {
			t.Fatalf("policy=%v empty result code=%s want INVALID_ARGUMENT", policy, result.Status.Code)
		}
		if len(result.Receipts) != 0 || len(result.Values) != 0 {
			t.Fatalf("empty result must carry no receipts/values: %#v", result)
		}
		if policy != nil && (result.Contract == nil || result.Contract.Met) {
			t.Fatalf("empty fan-out contract must be a deterministic failure: %#v", result.Contract)
		}
	}

	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0,
		InvokerFunc(func(context.Context, Request, deadline.Budget) Receipt { return fs06OKReceipt("x", "y") }))
	result := f.RunAll(nil)
	if result.Status.Code != protocol.CodeInvalidArgument {
		t.Fatalf("RunAll(nil) code=%s", result.Status.Code)
	}
	contracted := f.RunAllWithPolicy([]Request{}, QuorumWithPrimary(2, "main"))
	if contracted.Status.Code != protocol.CodeInvalidArgument || contracted.ContractMet() {
		t.Fatalf("RunAllWithPolicy(empty)=%#v", contracted)
	}
	if f.Inflight() != 0 {
		t.Fatalf("empty run left inflight=%d", f.Inflight())
	}
}

// fs06GatedInvoker coordinates deterministic branch outcomes without sleeps.
type fs06GatedInvoker struct {
	mu       sync.Mutex
	entered  map[string]chan struct{}
	release  map[string]chan struct{}
	once     map[string]*sync.Once
	failCode map[string]protocol.Code
}

func fs06NewGatedInvoker() *fs06GatedInvoker {
	return &fs06GatedInvoker{
		entered:  map[string]chan struct{}{},
		release:  map[string]chan struct{}{},
		once:     map[string]*sync.Once{},
		failCode: map[string]protocol.Code{},
	}
}

func (g *fs06GatedInvoker) gate(branch string) (entered, release chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := make(chan struct{})
	r := make(chan struct{})
	g.entered[branch] = e
	g.release[branch] = r
	g.once[branch] = &sync.Once{}
	return e, r
}

func (g *fs06GatedInvoker) Invoke(ctx context.Context, req Request, _ deadline.Budget) Receipt {
	g.mu.Lock()
	entered := g.entered[req.Branch]
	release := g.release[req.Branch]
	code := g.failCode[req.Branch]
	once := g.once[req.Branch]
	g.mu.Unlock()
	if entered != nil && once != nil {
		once.Do(func() { close(entered) })
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return fs06FailReceipt(req.Branch, protocol.CodeCanceled, ctx.Err().Error())
		}
	}
	if code != 0 {
		return fs06FailReceipt(req.Branch, code, "gated failure for "+req.Branch)
	}
	return fs06OKReceipt(req.Branch, "value-"+req.Branch)
}

func TestDuplicateBranchesDeterministicLifecycleAndResult(t *testing.T) {
	inv := fs06NewGatedInvoker()
	_, releaseDup := inv.gate("dup")
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0, inv)

	ch1, err := f.Start(Request{Branch: "dup"})
	if err != nil {
		t.Fatal(err)
	}
	if f.Inflight() != 1 {
		t.Fatalf("after first Start inflight=%d want 1", f.Inflight())
	}
	ch2, err := f.Start(Request{Branch: "dup"}) // same key supersedes generation 1
	if err != nil {
		t.Fatal(err)
	}

	r1 := <-ch1
	if r1.Status.Code != protocol.CodeCanceled {
		t.Fatalf("superseded generation receipt=%s want CANCELED", r1.Status.Code)
	}
	// The finishing old generation must not delete the NEW generation's
	// inflight entry (generation-safe map).
	if f.Inflight() != 1 {
		t.Fatalf("after old generation settled inflight=%d want 1 (new generation still active)", f.Inflight())
	}

	close(releaseDup)
	r2 := <-ch2
	if !r2.Success() || string(r2.Value) != "value-dup" {
		t.Fatalf("new generation receipt=%#v", r2)
	}
	if f.Inflight() != 0 {
		t.Fatalf("after both settled inflight=%d want 0", f.Inflight())
	}

	// Aggregation of the two deterministic receipts: canonical (latest)
	// duplicate succeeds, both receipts retained.
	receipts := []Receipt{r1, r2}
	result := AggregateWith(receipts, QuorumWithPrimary(1, "dup"))
	if !result.ContractMet() || result.Status.Code != protocol.CodeOK {
		t.Fatalf("duplicate contract result=%#v", result)
	}
	if len(result.Receipts) != 2 {
		t.Fatalf("duplicate receipts must both be retained: %d", len(result.Receipts))
	}
	if string(result.Values["dup"]) != "value-dup" {
		t.Fatalf("canonical duplicate value=%q", result.Values["dup"])
	}
}

func TestRunAllWithPolicyDuplicateEndToEnd(t *testing.T) {
	// The invoker honors cancellation when the superseded generation
	// observes it; otherwise it completes. The Fanout cannot force an
	// invoker to respect ctx, so the deterministic guarantees are the
	// retained receipt pair, stable generation order and the canonical
	// latest outcome driving the contract.
	inv := InvokerFunc(func(ctx context.Context, req Request, _ deadline.Budget) Receipt {
		if err := ctx.Err(); err != nil {
			return fs06FailReceipt(req.Branch, protocol.CodeCanceled, err.Error())
		}
		return fs06OKReceipt(req.Branch, "value-dup")
	})
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0, inv)

	result := f.RunAllWithPolicy([]Request{{Branch: "dup"}, {Branch: "dup"}}, QuorumWithPrimary(1, "dup"))
	if !result.ContractMet() || result.Status.Code != protocol.CodeOK {
		t.Fatalf("end-to-end duplicate result=%#v", result.Status)
	}
	if len(result.Receipts) != 2 {
		t.Fatalf("want 2 receipts retained, got %d", len(result.Receipts))
	}
	for i, r := range result.Receipts {
		if r.Branch != "dup" {
			t.Fatalf("receipt %d branch=%q want dup", i, r.Branch)
		}
	}
	// Stable (Branch, Attempt) order with equal keys preserves submission
	// order: the second receipt is the superseding generation, whose context
	// was never cancelled and which therefore succeeds.
	if result.Receipts[1].Status.Code != protocol.CodeOK {
		t.Fatalf("superseding duplicate generation outcome=%s want OK", result.Receipts[1].Status.Code)
	}
	switch result.Receipts[0].Status.Code {
	case protocol.CodeOK, protocol.CodeCanceled:
	default:
		t.Fatalf("superseded duplicate generation outcome=%s is not OK/CANCELED", result.Receipts[0].Status.Code)
	}
	if string(result.Values["dup"]) != "value-dup" {
		t.Fatalf("canonical duplicate value=%q", result.Values["dup"])
	}
}

func TestStopCancelsInflightBranchesDeterministically(t *testing.T) {
	inv := InvokerFunc(func(ctx context.Context, req Request, _ deadline.Budget) Receipt {
		<-ctx.Done()
		return fs06FailReceipt(req.Branch, protocol.CodeCanceled, ctx.Err().Error())
	})
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0, inv)

	channels := make(map[string]<-chan Receipt)
	for _, branch := range []string{"a", "b", "c"} {
		ch, err := f.Start(Request{Branch: branch})
		if err != nil {
			t.Fatal(err)
		}
		channels[branch] = ch
	}
	if f.Inflight() != 3 {
		t.Fatalf("inflight=%d want 3", f.Inflight())
	}
	if n := f.Stop(); n != 3 {
		t.Fatalf("Stop canceled %d branches want 3", n)
	}
	if n := f.Stop(); n != 0 {
		t.Fatalf("second Stop returned %d want 0", n)
	}
	if _, err := f.Start(Request{Branch: "d"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start after Stop err=%v want ErrStopped", err)
	}

	receipts := make([]Receipt, 0, 3)
	for _, branch := range []string{"a", "b", "c"} {
		select {
		case r := <-channels[branch]:
			if r.Status.Code != protocol.CodeCanceled {
				t.Fatalf("branch %s status=%s want CANCELED", branch, r.Status.Code)
			}
			receipts = append(receipts, r)
		case <-time.After(2 * time.Second):
			t.Fatalf("branch %s receipt not delivered after Stop", branch)
		}
	}
	if f.Inflight() != 0 {
		t.Fatalf("inflight=%d want 0 after drain", f.Inflight())
	}

	// Cancelled branches are deterministic failures for the contract:
	// threshold of two successes is impossible.
	result := AggregateWith(receipts, QuorumWithPrimary(2, "a"))
	if result.Status.Code != protocol.CodeContractUnmet {
		t.Fatalf("canceled fan-out contract status=%s", result.Status.Code)
	}
	if result.Contract.Met {
		t.Fatal("contract must fail for all-canceled branches")
	}
	if len(result.Receipts) != 3 {
		t.Fatal("all cancellation receipts must be retained")
	}
}

func TestLateFailureRetainedAfterQuorumMet(t *testing.T) {
	inv := fs06NewGatedInvoker()
	lateEntered, lateRelease := inv.gate("late")
	inv.failCode["late"] = protocol.CodeUnavailable
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0, inv)

	done := make(chan Result, 1)
	go func() {
		done <- f.RunAllWithPolicy([]Request{
			{Branch: "primary", Payload: []byte("main")},
			{Branch: "fast", Payload: []byte("fast")},
			{Branch: "late", Payload: []byte("late")},
		}, QuorumWithPrimary(2, "primary"))
	}()
	fs06WaitSignal(t, lateEntered, "late branch entry")
	close(lateRelease)

	select {
	case result := <-done:
		if !result.ContractMet() || result.Status.Code != protocol.CodeOK {
			t.Fatalf("quorum contract should be met despite late failure: %#v", result.Status)
		}
		if result.Factual.Code != protocol.CodePartial {
			t.Fatalf("raw mix should be PARTIAL, got %s", result.Factual.Code)
		}
		var late *Receipt
		for i := range result.Receipts {
			if result.Receipts[i].Branch == "late" {
				late = &result.Receipts[i]
			}
		}
		if late == nil || late.Status.Code != protocol.CodeUnavailable {
			t.Fatalf("late failure receipt discarded or wrong: %#v", late)
		}
		if detail := result.Factual.Details["late"]; detail == "" || !strings.Contains(detail, "gated failure for late") {
			t.Fatalf("late failure reason missing from factual details: %#v", result.Factual.Details)
		}
		if result.Status.Code != protocol.CodeOK {
			t.Fatalf("contract met must report OK; status=%s", result.Status.Code)
		}
		if string(result.Values["primary"]) != "value-primary" || string(result.Values["fast"]) != "value-fast" {
			t.Fatalf("early success values lost: %#v", result.Values)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunAllWithPolicy blocked on late branch beyond release")
	}
}

func TestFanoutDefaultPolicyField(t *testing.T) {
	inv := InvokerFunc(func(_ context.Context, req Request, _ deadline.Budget) Receipt {
		if req.Branch == "primary" {
			return fs06OKReceipt("primary", "p")
		}
		return fs06FailReceipt(req.Branch, protocol.CodeUnavailable, "x")
	})
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0, inv)
	f.Policy = QuorumWithPrimary(2, "primary") // only one success -> unmet

	result := f.RunAll([]Request{{Branch: "primary"}, {Branch: "other"}})
	if result.Status.Code != protocol.CodeContractUnmet || result.ContractMet() {
		t.Fatalf("Fanout.Policy should apply to RunAll: %#v", result.Status)
	}
	// Explicit policy on RunAllWithPolicy overrides the field.
	met := f.RunAllWithPolicy([]Request{{Branch: "primary"}, {Branch: "other"}}, RequirePrimary("primary"))
	if met.Status.Code != protocol.CodeOK || !met.ContractMet() {
		t.Fatalf("explicit policy should win: %#v", met.Status)
	}
}

func TestRequireSuccessfulBranchesCountsDistinct(t *testing.T) {
	receipts := []Receipt{
		fs06OKReceipt("main", "1"),
		{Branch: "main", Attempt: 1, Status: protocol.OK(), Value: []byte("2")},
		fs06OKReceipt("other", "3"),
	}
	d := RequireSuccessfulBranches(2)(receipts)
	if !d.Met || d.Details["observed"] != "2" {
		t.Fatalf("distinct branch quorum decision=%#v", d)
	}
	d = RequireSuccessfulBranches(3)(receipts)
	if d.Met {
		t.Fatalf("only 2 distinct branches, threshold 3 must fail: %#v", d)
	}
}

func TestStrategyInterfaceInterop(t *testing.T) {
	var s Strategy = StrategyFunc(func(receipts []Receipt) Decision {
		return RequireSuccessCount(1)(receipts)
	})
	if !s.Evaluate([]Receipt{fs06OKReceipt("a", "x")}).Met {
		t.Fatal("StrategyFunc interop broken")
	}
	// A bare function literal converts directly to Policy and satisfies
	// Strategy through its Evaluate method.
	custom := Policy(func(receipts []Receipt) Decision {
		return RequireBranch("custom")(receipts)
	})
	var asStrategy Strategy = custom
	if !asStrategy.Evaluate([]Receipt{fs06OKReceipt("custom", "x")}).Met {
		t.Fatal("Policy must satisfy Strategy")
	}
}

func TestEmptyBranchNameIsADeterministicIdentity(t *testing.T) {
	// A request with an empty Branch name is still a valid stable branch
	// identity ("" sorts first, groups under ""), not a zero-length set.
	receipts := []Receipt{fs06OKReceipt("a", "a-value"), fs06OKReceipt("", "empty-name-value")}
	policy := AllOf(RequireSuccessCount(2), RequirePrimary(""))
	result := AggregateWith(receipts, policy)
	if result.Status.Code != protocol.CodeOK || !result.ContractMet() {
		t.Fatalf("empty-name contract result=%#v", result.Status)
	}
	if string(result.Values[""]) != "empty-name-value" {
		t.Fatalf("empty branch value lost: %#v", result.Values)
	}
	if result.Receipts[0].Branch != "" || result.Receipts[1].Branch != "a" {
		t.Fatalf("empty branch must sort first: %#v", result.Receipts)
	}
	d := RequireBranch("")(receipts)
	if !d.Met || d.Details["submitted"] != "1" {
		t.Fatalf("RequireBranch(\"\") decision=%#v", d)
	}
}

func TestDeclarativeContractSpecAndConcreteEntryPoints(t *testing.T) {
	receipts := []Receipt{
		fs06OKReceipt("main", "main"),
		fs06OKReceipt("replica", "r"),
		fs06FailReceipt("laggard", protocol.CodeUnavailable, "late"),
	}
	spec := Contract{MinSuccesses: 2, Primary: "main"}
	met, reason := spec.Check(receipts)
	if !met || reason == "" {
		t.Fatalf("Contract.Check met=%v reason=%q", met, reason)
	}
	if !spec.Evaluate(receipts).Met {
		t.Fatal("Contract must satisfy Strategy")
	}
	if r := AggregateContract(receipts, 2, "main"); r.Status.Code != protocol.CodeOK || !r.ContractMet() {
		t.Fatalf("AggregateContract=%#v", r.Status)
	}
	if err := ContractError(AggregateContract(receipts, 2, "main")); err != nil {
		t.Fatalf("satisfied contract error: %v", err)
	}

	bad := AggregateContract([]Receipt{fs06OKReceipt("main", "m"), fs06FailReceipt("r", protocol.CodeUnavailable, "x")}, 2, "main")
	if bad.Status.Code != protocol.CodeContractUnmet || bad.ContractMet() {
		t.Fatalf("bad contract result=%#v", bad.Status)
	}
	if !errors.Is(ContractError(bad), ErrContractNotMet) {
		t.Fatalf("ContractError must wrap ErrContractNotMet, got %v", ContractError(bad))
	}

	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}, 0,
		InvokerFunc(func(_ context.Context, req Request, _ deadline.Budget) Receipt {
			if req.Branch == "down" {
				return fs06FailReceipt(req.Branch, protocol.CodeUnavailable, "down")
			}
			return fs06OKReceipt(req.Branch, string(req.Payload))
		}))
	// Concrete RunContract signature: quorum 2 + primary "main".
	r := f.RunContract([]Request{
		{Branch: "main", Payload: []byte("m")},
		{Branch: "replica", Payload: []byte("r")},
		{Branch: "down"},
	}, 2, "main")
	if r.Status.Code != protocol.CodeOK || !r.ContractMet() || len(r.Receipts) != 3 {
		t.Fatalf("RunContract met result=%#v", r.Status)
	}
	badRun := f.RunContract([]Request{{Branch: "main", Payload: []byte("m")}, {Branch: "down"}}, 2, "main")
	if badRun.Status.Code != protocol.CodeContractUnmet {
		t.Fatalf("RunContract unmet status=%s", badRun.Status.Code)
	}
}
