package bridge

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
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

func TestStoppedBranchesCiteSameChainAndRejectMetadata(t *testing.T) {
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	var mu sync.Mutex
	seen := map[string]protocol.CauseID{}
	invoker := InvokerFunc(func(ctx context.Context, request Request, _ deadline.Budget) Receipt {
		<-ctx.Done()
		receipt := Receipt{Branch: request.Branch, Attempt: request.Attempt, Header: metadata.Empty(), Trailer: metadata.Empty(), Status: protocol.ErrorStatus(protocol.CodeCanceled, ctx.Err().Error())}
		if chain, ok := protocol.CauseReceiptFromContext(ctx); ok {
			mu.Lock()
			seen[request.Branch] = chain.ID
			mu.Unlock()
			receipt = receipt.WithCause(chain)
		}
		return receipt
	})
	f := NewFanout(clock, deadline.Budget{Deadline: now.Add(time.Hour), StartBy: now.Add(time.Hour)}, 0, invoker)
	var channels []<-chan Receipt
	for _, branch := range []string{"a", "b"} {
		ch, err := f.Start(Request{Branch: branch})
		if err != nil {
			t.Fatal(err)
		}
		channels = append(channels, ch)
	}
	origin := protocol.NewCauseReceipt("upstream", protocol.CauseLocalCancel, "user canceled")
	f.StopWithCause(origin)
	for _, ch := range channels {
		receipt := <-ch
		if receipt.Cause != origin.ID || receipt.Receipt.Root != protocol.CauseLocalCancel {
			t.Fatalf("receipt=%#v", receipt.Receipt)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("branches joined chain: %#v", seen)
	}
	for branch, id := range seen {
		if id != origin.ID {
			t.Fatalf("branch %s id=%q want %q", branch, id, origin.ID)
		}
	}
}

func TestReceiptNeverContainsPolicyControlledMetadata(t *testing.T) {
	receipt := protocol.NewCauseReceipt("root", protocol.CauseLocalCancel, "user canceled")
	encoded, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"authorization", "traceparent", "connection", "baggage"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("receipt leaked %q: %s", forbidden, encoded)
		}
	}
}
