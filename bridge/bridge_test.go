package bridge

import (
	"context"
	"testing"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

func TestAggregateStableAndKeepsSuccess(t *testing.T) {
	receipts := []Receipt{
		{Branch: "z", Status: protocol.ErrorStatus(protocol.CodeUnavailable, "down"), Header: metadata.Empty(), Trailer: metadata.Empty()},
		{Branch: "a", Status: protocol.OK(), Value: []byte("value"), Header: metadata.Empty(), Trailer: metadata.Empty()},
	}
	result := Aggregate(receipts)
	if result.Status.Code != protocol.CodePartial || string(result.Values["a"]) != "value" {
		t.Fatalf("result=%#v", result)
	}
	if result.Receipts[0].Branch != "a" || result.Receipts[1].Branch != "z" {
		t.Fatalf("unstable order: %#v", result.Receipts)
	}
}

func TestFanoutRejectsBranchWithoutReturnBudget(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	f := NewFanout(clock, deadline.Budget{Deadline: now.Add(time.Second), StartBy: now.Add(time.Second)}, 800*time.Millisecond, InvokerFunc(func(context.Context, Request, deadline.Budget) Receipt { return Receipt{} }))
	if _, err := f.Start(Request{Branch: "late", MinimumWork: 300 * time.Millisecond}); err == nil {
		t.Fatal("branch started without enough budget")
	}
}

func TestFanoutPartialFailure(t *testing.T) {
	now := time.Now()
	invoker := InvokerFunc(func(_ context.Context, request Request, _ deadline.Budget) Receipt {
		status := protocol.OK()
		if request.Branch == "b" {
			status = protocol.ErrorStatus(protocol.CodeUnavailable, "offline")
		}
		return Receipt{Branch: request.Branch, Status: status, Value: request.Payload, Header: metadata.Empty(), Trailer: metadata.Empty()}
	})
	f := NewFanout(deadline.RealClock{}, deadline.Budget{Deadline: now.Add(time.Minute), StartBy: now.Add(time.Minute)}, 0, invoker)
	result := f.RunAll([]Request{{Branch: "a", Payload: []byte("one")}, {Branch: "b", Payload: []byte("two")}})
	if result.Status.Code != protocol.CodePartial || string(result.Values["a"]) != "one" {
		t.Fatalf("result=%#v", result)
	}
}

func TestReceiptClonePreservesBagsAndIsolatesValue(t *testing.T) {
	hb := metadata.NewBuilder(1024)
	_ = hb.Add("k-bin", []byte{1, 0, 2})
	tb := metadata.NewBuilder(1024)
	_ = tb.Add("note", []byte("hello"))
	r := Receipt{
		Branch: "x", Status: protocol.OK(), Value: []byte("payload"),
		Header: hb.Seal(), Trailer: tb.Seal(),
	}
	clone := r.Clone()
	// Immutable bags survive the clone with full fidelity.
	if hv, ok := clone.Header.First("k-bin"); !ok || !hv.Binary || string(hv.Bytes) != string([]byte{1, 0, 2}) {
		t.Fatalf("header bag damaged by Clone: %#v", hv)
	}
	if tv, ok := clone.Trailer.First("note"); !ok || string(tv.Bytes) != "hello" {
		t.Fatalf("trailer bag damaged by Clone: %#v", tv)
	}
	// The mutable Value is still an independent copy.
	clone.Value[0] = 'X'
	if string(r.Value) != "payload" {
		t.Fatal("Receipt.Clone aliased the mutable Value slice")
	}
}

func TestAggregateMergesHeadersInStableOrder(t *testing.T) {
	bag := func(value string) metadata.Bag {
		b := metadata.NewBuilder(1024)
		_ = b.Add("result", []byte(value))
		return b.Seal()
	}
	receipts := []Receipt{
		{Branch: "z", Status: protocol.OK(), Header: bag("z-value"), Trailer: metadata.Empty()},
		{Branch: "a", Status: protocol.OK(), Header: bag("a-value"), Trailer: bag("t-a")},
	}
	result := Aggregate(receipts)
	values := result.Header.Values["result"]
	if len(values) != 2 || values[0].Source != "a" || string(values[0].Value.Bytes) != "a-value" {
		t.Fatalf("header merge lost stable source order: %#v", values)
	}
	// MergeStable stays defensive: mutating an exposed merged payload must not
	// touch the source receipt's bag.
	values[0].Value.Bytes[0] = '~'
	src, _ := receipts[1].Header.First("result")
	if string(src.Bytes) != "a-value" {
		t.Fatalf("merged result aliased source bag: %q", src.Bytes)
	}
}

func slowReference(receipts []Receipt) Result {
	// Deliberately quadratic source ordering used only as a correctness oracle.
	copyReceipts := append([]Receipt(nil), receipts...)
	for i := 0; i < len(copyReceipts); i++ {
		for j := i + 1; j < len(copyReceipts); j++ {
			if copyReceipts[j].Branch < copyReceipts[i].Branch {
				copyReceipts[i], copyReceipts[j] = copyReceipts[j], copyReceipts[i]
			}
		}
	}
	return Aggregate(copyReceipts)
}

func BenchmarkAggregateReceipts(b *testing.B) {
	receipts := make([]Receipt, 10000)
	for i := range receipts {
		receipts[i] = Receipt{Branch: attemptString(protocol.Attempt(10000 - i)), Status: protocol.OK(), Value: []byte("v"), Header: metadata.Empty(), Trailer: metadata.Empty()}
	}
	want := slowReference(receipts[:100])
	got := Aggregate(receipts[:100])
	if len(want.Receipts) != len(got.Receipts) || want.Receipts[0].Branch != got.Receipts[0].Branch {
		b.Fatal("reference mismatch")
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Aggregate(receipts)
	}
}
