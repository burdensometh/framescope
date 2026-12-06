package call_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"framescope/bridge"
	"framescope/call"
	"framescope/completion"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/observe"
	"framescope/protocol"
)

// TestBranchAndObserveLogShareCauseID drives a cancellation from a call tree
// into a bridge fan-out and asserts that the observe log entry and the
// failed branch receipt name the same causal chain as the winning final.
func TestBranchAndObserveLogShareCauseID(t *testing.T) {
	tree := call.NewTree()
	root, err := call.New(call.Options{ID: "root", Tree: tree})
	if err != nil {
		t.Fatal(err)
	}
	child, err := call.New(call.Options{ID: "child", Parent: "root", Tree: tree})
	if err != nil {
		t.Fatal(err)
	}

	log := observe.NewLog()
	root.Cancel("user canceled")

	receipt, ok := child.Receipt()
	if !ok {
		t.Fatal("child has no cancellation receipt")
	}
	if !log.Append(observe.FinalEvent("child", "root", mustFinal(t, child), observe.KindFinal)) {
		t.Fatal("log rejected final event")
	}
	events := log.Events("child")
	if len(events) != 1 || events[0].Cause != receipt.ID {
		t.Fatalf("log events=%#v", events)
	}

	// A fan-out canceled by the same chain publishes one ID to every branch.
	now := time.Unix(0, 0)
	clock := deadline.NewManualClock(now)
	var mu sync.Mutex
	seen := map[string]protocol.CauseID{}
	invoker := bridge.InvokerFunc(func(ctx context.Context, req bridge.Request, _ deadline.Budget) bridge.Receipt {
		<-ctx.Done()
		branch := bridge.Receipt{Branch: req.Branch, Status: protocol.ErrorStatus(protocol.CodeCanceled, ctx.Err().Error()), Header: metadata.Empty(), Trailer: metadata.Empty()}
		if chain, ok := protocol.CauseReceiptFromContext(ctx); ok {
			mu.Lock()
			seen[req.Branch] = chain.ID
			mu.Unlock()
			branch = branch.WithCause(chain)
		}
		return branch
	})
	f := bridge.NewFanout(clock, deadline.Budget{Deadline: now.Add(time.Hour), StartBy: now.Add(time.Hour)}, 0, invoker)
	var chans []<-chan bridge.Receipt
	for _, branch := range []string{"x", "y"} {
		ch, err := f.Start(bridge.Request{Branch: branch})
		if err != nil {
			t.Fatal(err)
		}
		chans = append(chans, ch)
	}
	f.StopWithCause(receipt)

	for _, ch := range chans {
		branch := <-ch
		if branch.Cause != receipt.ID {
			t.Fatalf("branch cause=%q want %q", branch.Cause, receipt.ID)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for branch, id := range seen {
		if id != receipt.ID {
			t.Fatalf("branch %s joined %q, winning final %q", branch, id, receipt.ID)
		}
	}
	if len(seen) != 2 {
		t.Fatalf("branches did not observe the chain: %#v", seen)
	}
}

func mustFinal(t *testing.T, c *call.Call) completion.Final {
	t.Helper()
	f, ok := c.Final()
	if !ok {
		t.Fatal("call has no committed final")
	}
	return f
}
