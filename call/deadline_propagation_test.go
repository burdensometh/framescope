package call

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"framescope/completion"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

// treeWithDeadline builds a three-level call tree whose root carries a
// deadline driven by the manual clock.
func treeWithDeadline(t *testing.T) (*deadline.ManualClock, *Tree, *Call, *Call, *Call) {
	t.Helper()
	clock := deadline.NewManualClock(time.Unix(0, 0))
	tree := NewTree()
	root, err := New(Options{ID: "root", Tree: tree, Clock: clock,
		Budget: deadline.Budget{Deadline: clock.Now().Add(time.Second)}})
	if err != nil {
		t.Fatalf("root: %v", err)
	}
	child, err := New(Options{ID: "child", Parent: "root", Tree: tree})
	if err != nil {
		t.Fatalf("child: %v", err)
	}
	grand, err := New(Options{ID: "grand", Parent: "child", Tree: tree})
	if err != nil {
		t.Fatalf("grand: %v", err)
	}
	return clock, tree, root, child, grand
}

func TestDeadlinePropagatesToActiveDescendants(t *testing.T) {
	clock, _, root, child, grand := treeWithDeadline(t)

	clock.Advance(time.Second)
	// Wait on every call: the descendant waits return only once ancestor
	// deadline propagation has committed each of them.
	waitFinal(t, root)
	waitFinal(t, child)
	waitFinal(t, grand)

	for _, c := range []*Call{root, child, grand} {
		final, ok := c.Final()
		if !ok {
			t.Fatalf("%s never reached a final state", c.ID())
		}
		if final.Status.Code != protocol.CodeDeadlineExceeded {
			t.Fatalf("%s code=%s want DEADLINE_EXCEEDED (final=%#v)", c.ID(), final.Status.Code, final)
		}
	}
	if root.State() != StateFinal || child.State() != StateFinal || grand.State() != StateFinal {
		t.Fatalf("states: root=%s child=%s grand=%s", root.State(), child.State(), grand.State())
	}
}

func TestDeadlinePropagationKeepsCommittedTerminal(t *testing.T) {
	clock, _, root, child, grand := treeWithDeadline(t)

	// Child already committed a success before the ancestor deadline fires.
	childFinal, won, err := child.Complete(protocol.OK(), metadata.Empty())
	if err != nil || !won {
		t.Fatalf("child commit: won=%v err=%v", won, err)
	}
	// Grand already failed on its own; its terminal must also be preserved.
	if _, _, err := grand.Complete(protocol.ErrorStatus(protocol.CodeUnavailable, "down"), metadata.Empty()); err != nil {
		t.Fatalf("grand commit: %v", err)
	}

	clock.Advance(time.Second)
	waitFinal(t, root)

	rootFinal, ok := root.Final()
	if !ok || rootFinal.Status.Code != protocol.CodeDeadlineExceeded || rootFinal.Cause != completion.CauseDeadline {
		t.Fatalf("root final=%#v ok=%v", rootFinal, ok)
	}

	got, ok := child.Final()
	if !ok || !got.Status.Success() || got.Cause != completion.CauseRemote {
		t.Fatalf("child terminal overwritten: %#v ok=%v", got, ok)
	}
	if !got.Committed.Equal(childFinal.Committed) {
		t.Fatalf("child commit time changed: got=%v want=%v", got.Committed, childFinal.Committed)
	}

	grandFinal, _ := grand.Final()
	if grandFinal.Status.Code != protocol.CodeUnavailable {
		t.Fatalf("grand terminal overwritten: %#v", grandFinal)
	}
}

func TestNewChildRejectedAfterDeadline(t *testing.T) {
	clock, tree, root, child, _ := treeWithDeadline(t)
	clock.Advance(time.Second)
	waitFinal(t, root)
	waitFinal(t, child)

	// Direct child of the expired root.
	if _, err := New(Options{ID: "late", Parent: "root", Tree: tree}); !errors.Is(err, ErrParentFinal) {
		t.Fatalf("attach to expired root: want ErrParentFinal, got %v", err)
	}
	// Descendant of an expired interior node is rejected too.
	if _, err := New(Options{ID: "late2", Parent: "child", Tree: tree}); !errors.Is(err, ErrParentFinal) {
		t.Fatalf("attach to expired child: want ErrParentFinal, got %v", err)
	}
}

func TestNewChildRejectedAfterParentCancel(t *testing.T) {
	tree := NewTree()
	root, _ := New(Options{ID: "root", Tree: tree})
	if _, err := New(Options{ID: "child", Parent: "root", Tree: tree}); err != nil {
		t.Fatalf("child: %v", err)
	}
	root.Cancel("stop")

	if _, err := New(Options{ID: "late", Parent: "root", Tree: tree}); !errors.Is(err, ErrParentFinal) {
		t.Fatalf("attach to canceled root: want ErrParentFinal, got %v", err)
	}
	if _, err := New(Options{ID: "late2", Parent: "child", Tree: tree}); !errors.Is(err, ErrParentFinal) {
		t.Fatalf("attach to canceled child: want ErrParentFinal, got %v", err)
	}
}

func TestDeadlineWakesEveryBlockedRecv(t *testing.T) {
	clock, _, root, _, _ := treeWithDeadline(t)

	const waiters = 5
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	start := make(chan struct{})
	parked := make(chan struct{}, waiters)
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			<-start
			parked <- struct{}{}
			_, err := root.Recv()
			errs <- err
		}()
	}
	close(start)
	for i := 0; i < waiters; i++ {
		<-parked
	}
	// All waiters have entered Recv; give them a moment to park on the wake
	// channel before the deadline fires.
	time.Sleep(20 * time.Millisecond)

	clock.Advance(time.Second)
	waitFinal(t, root)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("not all blocked Recv calls returned after the deadline")
	}
	close(errs)
	for err := range errs {
		if err == nil {
			t.Fatal("blocked Recv returned nil error after deadline")
		}
	}
}

func TestHalfCloseWakesEveryBlockedRecvAndIsNotCancel(t *testing.T) {
	client, server, err := Pair(Options{ID: "hc-client"}, Options{ID: "hc-server"})
	if err != nil {
		t.Fatal(err)
	}

	const waiters = 4
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	start := make(chan struct{})
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			<-start
			_, err := server.Recv()
			errs <- err
		}()
	}
	close(start)
	time.Sleep(20 * time.Millisecond)

	// Half-close of the client's send side must surface as a remote close,
	// never as cancellation, and must release every blocked Recv.
	if err := client.CloseSend(); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("not all blocked Recv calls returned after half-close")
	}
	close(errs)
	for err := range errs {
		if !errors.Is(err, ErrRemoteClosed) {
			t.Fatalf("half-close err=%v want ErrRemoteClosed", err)
		}
	}
	if server.State() != StateRemoteHalfClosed {
		t.Fatalf("server state=%s want remote-half-closed", server.State())
	}
	if final, ok := server.Final(); ok {
		t.Fatalf("half-close must not finalize/cancel the call: %#v", final)
	}
}

func TestWaitReturnsAfterDeadline(t *testing.T) {
	clock, _, root, _, _ := treeWithDeadline(t)
	got := make(chan completion.Final, 1)
	go func() { got <- root.Wait() }()
	clock.Advance(time.Second)
	select {
	case final := <-got:
		if final.Status.Code != protocol.CodeDeadlineExceeded {
			t.Fatalf("Wait final=%#v", final)
		}
	case <-time.After(time.Second):
		t.Fatal("Wait stayed blocked after the deadline")
	}
}

func TestHalfCloseKeepsOppositeDirectionUsableAfterWake(t *testing.T) {
	client, server, err := Pair(Options{ID: "o-client"}, Options{ID: "o-server"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Send([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Recv(); err != nil {
		t.Fatal(err)
	}
	// Remote half-close on the receive side must not poison server->client.
	if err := server.Send([]byte("response")); err != nil {
		t.Fatalf("half-close canceled opposite direction: %v", err)
	}
	got, err := client.Recv()
	if err != nil || string(got) != "response" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestSendAfterDeadlineReturnsFinal(t *testing.T) {
	clock, tree, root, _, _ := treeWithDeadline(t)
	child, err := New(Options{ID: "send-child", Parent: "root", Tree: tree})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := New(Options{ID: "send-peer"})
	if err != nil {
		t.Fatal(err)
	}
	child.peer = peer
	peer.peer = child

	clock.Advance(time.Second)
	waitFinal(t, root)
	waitFinal(t, child)

	if err := child.Send([]byte("late")); err != ErrFinal {
		t.Fatalf("Send after ancestor deadline: err=%v want ErrFinal", err)
	}
}

func TestDeadlineMixedTreePreservesAndTerminates(t *testing.T) {
	clock := deadline.NewManualClock(time.Unix(0, 0))
	tree := NewTree()
	root, err := New(Options{ID: "root", Tree: tree, Clock: clock,
		Budget: deadline.Budget{Deadline: clock.Now().Add(time.Second)}})
	if err != nil {
		t.Fatal(err)
	}
	done, err := New(Options{ID: "done", Parent: "root", Tree: tree})
	if err != nil {
		t.Fatal(err)
	}
	open, err := New(Options{ID: "open", Parent: "root", Tree: tree})
	if err != nil {
		t.Fatal(err)
	}

	// One branch commits OK before the deadline; the sibling stays active.
	if _, won, err := done.Complete(protocol.OK(), metadata.Empty()); err != nil || !won {
		t.Fatalf("done commit: won=%v err=%v", won, err)
	}

	clock.Advance(time.Second)
	waitFinal(t, root)
	waitFinal(t, open)

	if f, _ := done.Final(); !f.Status.Success() {
		t.Fatalf("committed branch altered: %#v", f)
	}
	if f, _ := open.Final(); f.Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("active branch not deadline-terminated: %#v", f)
	}
}

// TestDeadlineRacesWithConcurrentAttach hammers the exact TOCTOU window where
// a deadline turns a parent terminal while goroutines try to attach children.
// A manual clock keeps expiry deterministic while the attaches genuinely run
// concurrently with the deadline goroutine. Every attach must either succeed
// while the parent is active or fail with ErrParentFinal; a child must never
// land under an already-terminal parent, and every attached child must itself
// be terminated by propagation.
func TestDeadlineRacesWithConcurrentAttach(t *testing.T) {
	const racers = 64
	for iter := 0; iter < 25; iter++ {
		clock := deadline.NewManualClock(time.Unix(0, 0))
		tree := NewTree()
		rootID := protocol.CallID(fmt.Sprintf("root-%d", iter))
		root, err := New(Options{ID: rootID, Tree: tree, Clock: clock,
			Budget: deadline.Budget{Deadline: clock.Now().Add(time.Nanosecond)}})
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		errs := make(chan error, racers)
		attached := make(chan protocol.CallID, racers)
		begin := make(chan struct{})
		wg.Add(racers)
		for i := 0; i < racers; i++ {
			i := i
			go func() {
				defer wg.Done()
				<-begin
				id := protocol.CallID(fmt.Sprintf("c-%d-%d", iter, i))
				c, err := New(Options{ID: id, Parent: rootID, Tree: tree})
				if err != nil {
					if !errors.Is(err, ErrParentFinal) && !errors.Is(err, ErrUnknownParent) {
						errs <- fmt.Errorf("unexpected attach error: %w", err)
					}
					return
				}
				attached <- c.ID()
			}()
		}
		close(begin)
		// Fire the deadline concurrently with the racing attaches.
		clock.Advance(time.Nanosecond)
		wg.Wait()
		close(errs)
		close(attached)
		for err := range errs {
			t.Fatal(err)
		}

		// Once the deadline is delivered, no further attach may succeed.
		waitFinal(t, root)
		if !tree.IsTerminal(rootID) {
			t.Fatal("root not marked terminal after deadline")
		}
		if _, err := New(Options{ID: protocol.CallID(fmt.Sprintf("after-%d", iter)), Parent: rootID, Tree: tree}); !errors.Is(err, ErrParentFinal) {
			t.Fatalf("post-deadline attach: want ErrParentFinal, got %v", err)
		}

		// Every child that did attach must itself have been terminated by the
		// deadline propagation, proving none was orphaned under a final parent.
		for id := range attached {
			node := tree.nodes[id]
			if node == nil {
				t.Fatalf("attached child %s missing from tree", id)
			}
			if !tree.IsTerminal(id) {
				t.Fatalf("attached child %s left active after root deadline", id)
			}
		}
	}
}

// waitFinal blocks until c reaches a committed final state, failing the test
// on timeout. It is the deterministic synchronization point for deadline and
// cancellation delivery, including propagation to descendants.
func waitFinal(t *testing.T, c *Call) completion.Final {
	t.Helper()
	got := make(chan completion.Final, 1)
	go func() { got <- c.Wait() }()
	select {
	case final := <-got:
		return final
	case <-time.After(time.Second):
		t.Fatalf("call %s never reached a final state", c.ID())
		return completion.Final{}
	}
}
