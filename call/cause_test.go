package call

import (
	"sync"
	"testing"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

func TestCancelChainSharesOneIDAcrossHops(t *testing.T) {
	tree := NewTree()
	root, _ := New(Options{ID: "root", Tree: tree})
	child, _ := New(Options{ID: "child", Parent: "root", Tree: tree})
	grand, _ := New(Options{ID: "grand", Parent: "child", Tree: tree})

	root.Cancel("user canceled")

	want := map[protocol.CallID]struct {
		direct protocol.CauseKind
		hop    protocol.CallID
	}{
		"root":  {protocol.CauseLocalCancel, "root"},
		"child": {protocol.CauseParentCancel, "child"},
		"grand": {protocol.CauseParentCancel, "grand"},
	}
	var id protocol.CauseID
	for _, c := range []*Call{root, child, grand} {
		receipt, ok := c.Receipt()
		if !ok {
			t.Fatalf("%s has no receipt", c.ID())
		}
		if id == "" {
			id = receipt.ID
		}
		if receipt.ID != id {
			t.Fatalf("%s chain id %q != %q", c.ID(), receipt.ID, id)
		}
		if receipt.Root != protocol.CauseLocalCancel || receipt.Origin != "root" {
			t.Fatalf("%s lost upstream root: %#v", c.ID(), receipt)
		}
		expected := want[c.ID()]
		if receipt.Direct != expected.direct || receipt.Hop != expected.hop {
			t.Fatalf("%s direct=%v hop=%v", c.ID(), receipt.Direct, receipt.Hop)
		}
		event := lastEventOf(c, EventFinal)
		if event == nil || event.Cause != id {
			t.Fatalf("%s final event cause=%v want %q", c.ID(), event, id)
		}
	}
}

func TestDeadlineRootSurvivesAncestorPropagation(t *testing.T) {
	tree := NewTree()
	root, _ := New(Options{ID: "root", Tree: tree})
	child, _ := New(Options{ID: "child", Parent: "root", Tree: tree})

	// A deadline is the root of the chain; descendants must see the deadline
	// root even though their direct reason is an ancestor cancellation.
	root.CancelFromParentReceipt(protocol.NewCauseReceipt("upstream", protocol.CauseDeadline, "deadline exceeded"), "deadline exceeded")
	receipt, ok := root.Receipt()
	if !ok || receipt.Root != protocol.CauseDeadline {
		t.Fatalf("root receipt=%#v ok=%v", receipt, ok)
	}
	child.CancelFromParentReceipt(receipt, "ancestor canceled")
	childReceipt, _ := child.Receipt()
	if childReceipt.ID != receipt.ID || childReceipt.Root != protocol.CauseDeadline || childReceipt.Direct != protocol.CauseParentCancel {
		t.Fatalf("child receipt=%#v", childReceipt)
	}
	final, _ := child.Final()
	if final.Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("child code=%v want deadline", final.Status.Code)
	}
	event := lastEventOf(child, EventFinal)
	if event == nil || event.Cause != receipt.ID {
		t.Fatalf("child final event=%v", event)
	}
}

func TestRaceFinalStillHasExactlyOneWinner(t *testing.T) {
	clock := deadline.NewManualClock(time.Unix(0, 0))
	c, _ := New(Options{ID: "racer", Clock: clock, Budget: deadline.Budget{Deadline: clock.Now().Add(time.Second)}})
	var wg sync.WaitGroup
	winners := make(chan bool, 2)
	start := make(chan struct{})
	run := func(fn func()) {
		defer wg.Done()
		<-start
		fn()
	}
	wg.Add(2)
	go run(func() { _, won, _ := c.Complete(protocol.OK(), metadata.Empty()); winners <- won })
	go run(func() {
		_, won, _ := c.commitWithReceipt(
			protocol.ErrorStatus(protocol.CodeCanceled, "local"), metadata.Empty(),
			protocol.CauseLocalCancel, protocol.NewCauseReceipt("racer", protocol.CauseLocalCancel, "local"))
		winners <- won
	})
	close(start)
	wg.Wait()
	close(winners)

	final, ok := c.Final()
	if !ok {
		t.Fatal("no final committed")
	}
	count := 0
	for won := range winners {
		if won {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("final winners=%d want 1", count)
	}
	events := c.Events()
	var finals int
	for _, event := range events {
		if event.Kind == EventFinal {
			finals++
			if event.Cause != final.Receipt.ID {
				t.Fatalf("event cause %q != winning final cause %q", event.Cause, final.Receipt.ID)
			}
		}
	}
	if finals != 1 {
		t.Fatalf("final events=%d want 1", finals)
	}
}

func lastEventOf(c *Call, kind EventKind) *Event {
	events := c.Events()
	for i := range events {
		if events[i].Kind == kind {
			return &events[i]
		}
	}
	return nil
}

func TestMalformedInboundReceiptStillYieldsID(t *testing.T) {
	child, err := New(Options{ID: "child"})
	if err != nil {
		t.Fatal(err)
	}
	child.CancelWithReceipt(protocol.CauseReceipt{Direct: protocol.CauseLocalCancel}, "stop")
	receipt, ok := child.Receipt()
	if !ok || receipt.ID == "" {
		t.Fatalf("receipt=%#v ok=%v", receipt, ok)
	}
	if receipt.Direct != protocol.CauseParentCancel || receipt.Root != protocol.CauseLocalCancel {
		t.Fatalf("malformed receipt not normalized: %#v", receipt)
	}
}

func TestDescendantsCiteWinningFinalNotLosingCancel(t *testing.T) {
	tree := NewTree()
	root, _ := New(Options{ID: "root", Tree: tree})
	child, _ := New(Options{ID: "child", Parent: "root", Tree: tree})

	// Remote success commits first; a later local cancel loses the race.
	if _, won, err := root.Complete(protocol.OK(), metadata.Empty()); err != nil || !won {
		t.Fatalf("remote won=%v err=%v", won, err)
	}
	root.Cancel("too late")

	rootReceipt, _ := root.Receipt()
	childReceipt, _ := child.Receipt()
	if rootReceipt.ID != childReceipt.ID {
		t.Fatalf("descendant cites %q, winner %q", childReceipt.ID, rootReceipt.ID)
	}
	if rootReceipt.Root != protocol.CauseRemote || childReceipt.Root != protocol.CauseRemote {
		t.Fatalf("root causes: parent=%v child=%v", rootReceipt.Root, childReceipt.Root)
	}
}
