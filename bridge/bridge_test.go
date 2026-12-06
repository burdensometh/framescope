package bridge

import (
	"bytes"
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

func TestAggregateAttributesTrailerFailure(t *testing.T) {
	failedTrailer := metadata.NewBuilder(1024)
	_ = failedTrailer.Add("retry-after", []byte("10"))
	_ = failedTrailer.Add("trace-bin", []byte{0x00, 0xff})
	okTrailer := metadata.NewBuilder(1024)
	_ = okTrailer.Add("retry-after", []byte("1"))
	receipts := []Receipt{
		{Branch: "z", Status: protocol.ErrorStatus(protocol.CodeUnavailable, "down"), Header: metadata.Empty(), Trailer: failedTrailer.Seal()},
		{Branch: "a", Status: protocol.OK(), Value: []byte("value"), Header: metadata.Empty(), Trailer: okTrailer.Seal()},
	}
	result := Aggregate(receipts)

	// A successful branch wins single-value selection over a failed one.
	value, ok, err := result.Trailer.Select("retry-after", metadata.SelectionPolicy{})
	if err != nil || !ok || string(value.Bytes) != "1" {
		t.Fatalf("select=%q ok=%v err=%v", value.Bytes, ok, err)
	}
	// The failed branch remains in the audit trail with its status.
	failed := result.Trailer.FailedSources()
	if len(failed) != 1 || failed[0].Source != "z" || failed[0].Values != 2 {
		t.Fatalf("failed sources=%#v", failed)
	}
	if failed[0].Status.Code != protocol.CodeUnavailable {
		t.Fatalf("failed status lost: %#v", failed[0])
	}
	// Binary trailer values survive the merge untouched.
	binary, ok, err := result.Trailer.Select("trace-bin", metadata.SelectionPolicy{AllowFailed: true})
	if err != nil || !ok || !binary.Binary || !bytes.Equal(binary.Bytes, []byte{0x00, 0xff}) {
		t.Fatalf("binary=%+v ok=%v err=%v", binary, ok, err)
	}
}
