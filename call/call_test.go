package call

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

func TestHalfCloseStillAllowsOppositeDirection(t *testing.T) {
	client, server, err := Pair(Options{ID: "client"}, Options{ID: "server"})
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
	if err := server.Send([]byte("response")); err != nil {
		t.Fatalf("half-close canceled opposite direction: %v", err)
	}
	got, err := client.Recv()
	if err != nil || string(got) != "response" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestQueuedMessageDeliveredBeforeFinal(t *testing.T) {
	client, server, _ := Pair(Options{ID: "client"}, Options{ID: "server"})
	_ = server.Send([]byte("last"))
	_, _, _ = server.Complete(protocol.OK(), metadata.Empty())
	msg, err := client.Recv()
	if err != nil || string(msg) != "last" {
		t.Fatalf("message lost before final: %q %v", msg, err)
	}
	_, err = client.Recv()
	if !errors.Is(err, ErrRemoteClosed) {
		t.Fatalf("want remote closed, got %v", err)
	}
}

func TestDeadlineCommitsAndWakesRecv(t *testing.T) {
	clock := deadline.NewManualClock(time.Unix(0, 0))
	c, err := New(Options{ID: "deadline", Clock: clock, Budget: deadline.Budget{Deadline: clock.Now().Add(time.Second)}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := c.Recv(); done <- err }()
	clock.Advance(time.Second)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("recv unexpectedly succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("recv stayed blocked")
	}
	final, ok := c.Final()
	if !ok || final.Status.Code != protocol.CodeDeadlineExceeded {
		t.Fatalf("final=%#v ok=%v", final, ok)
	}
}

func TestTreeCancellationPropagatesToDescendants(t *testing.T) {
	tree := NewTree()
	root, _ := New(Options{ID: "root", Tree: tree})
	child, _ := New(Options{ID: "child", Parent: "root", Tree: tree})
	grand, _ := New(Options{ID: "grand", Parent: "child", Tree: tree})
	root.Cancel("stop")
	for _, c := range []*Call{root, child, grand} {
		final, ok := c.Final()
		if !ok || final.Status.Code != protocol.CodeCanceled {
			t.Fatalf("%s not canceled: %#v", c.ID(), final)
		}
	}
}

// quotaPair builds a pair whose client directions are limited to `limit`
// accepted-but-unread messages.
func quotaPair(t *testing.T, limit int) (*Call, *Call) {
	t.Helper()
	client, server, err := Pair(Options{ID: "client", Quota: limit}, Options{ID: "server"})
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func TestQuotaBlocksUntilPeerReads(t *testing.T) {
	client, server := quotaPair(t, 2)
	for i := 0; i < 2; i++ {
		if err := client.Send([]byte("m")); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if _, _, available := client.Quota(); available != 0 {
		t.Fatalf("available=%d want 0", available)
	}

	done := make(chan error, 1)
	go func() { done <- client.Send([]byte("third")) }()
	select {
	case err := <-done:
		t.Fatalf("send did not block: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	if got, err := server.Recv(); err != nil || string(got) != "m" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocked send failed after quota returned: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked send stayed blocked after quota returned")
	}
	if _, outstanding, available := client.Quota(); outstanding != 2 || available != 0 {
		t.Fatalf("outstanding=%d available=%d", outstanding, available)
	}
}

func TestQuotaReturnedOnlyOnActualRead(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := client.TrySend([]byte("two")); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("want quota exceeded, got %v", err)
	}
	if server.Queued() != 1 {
		t.Fatalf("rejected message leaked into peer queue: %d", server.Queued())
	}
	blocked := make(chan error, 1)
	go func() { blocked <- client.Send([]byte("two")) }()
	select {
	case err := <-blocked:
		t.Fatalf("blocked send released without a read: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if got, err := server.Recv(); err != nil || string(got) != "one" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
	if err := <-blocked; err != nil {
		t.Fatalf("send after read: %v", err)
	}
	if got, err := server.Recv(); err != nil || string(got) != "two" {
		t.Fatalf("queued message lost: %q %v", got, err)
	}
	if _, outstanding, _ := client.Quota(); outstanding != 0 {
		t.Fatalf("outstanding=%d want 0", outstanding)
	}
}

func TestQuotaIsPerDirection(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("c2s")); err != nil {
		t.Fatal(err)
	}
	// The opposite direction has its own independent meter: the server has no
	// limit at all and can also send while the client's slot is unread.
	if err := server.Send([]byte("s2c")); err != nil {
		t.Fatalf("opposite direction blocked: %v", err)
	}
	if got, err := client.Recv(); err != nil || string(got) != "s2c" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
	if got, err := server.Recv(); err != nil || string(got) != "c2s" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestSendCancelWhileBlockedDoesNotQueueMessage(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("first")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- client.SendContext(ctx, []byte("never")) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrSendCanceled) {
			t.Fatalf("want send canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled send did not return")
	}
	if server.Queued() != 1 {
		t.Fatalf("canceled payload appeared in peer queue: %d", server.Queued())
	}
	if got, err := server.Recv(); err != nil || string(got) != "first" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestSendTimeoutWhileBlocked(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("first")); err != nil {
		t.Fatal(err)
	}
	err := client.SendWithTimeout([]byte("late"), 30*time.Millisecond)
	if !errors.Is(err, ErrSendTimeout) {
		t.Fatalf("want send timeout, got %v", err)
	}
	if server.Queued() != 1 {
		t.Fatalf("timed-out payload appeared in peer queue: %d", server.Queued())
	}
	_ = server
}

func TestCallFinalEndsBlockedSend(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("first")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- client.Send([]byte("blocked")) }()
	time.Sleep(50 * time.Millisecond)
	client.Cancel("stop")
	select {
	case err := <-done:
		if !errors.Is(err, ErrFinal) && err == nil {
			t.Fatalf("send after cancel = %v", err)
		}
		if err != nil && err.Error() == "" {
			t.Fatal("empty error")
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not wake blocked send")
	}
	if server.Queued() != 1 {
		t.Fatalf("rejected payload queued after cancel: %d", server.Queued())
	}
	_ = server
}

func TestPeerFinalEndsBlockedSend(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("first")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- client.Send([]byte("blocked")) }()
	time.Sleep(50 * time.Millisecond)
	_, _, _ = server.Complete(protocol.OK(), metadata.Empty())
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("send succeeded after peer final")
		}
	case <-time.After(time.Second):
		t.Fatal("peer final did not wake blocked send")
	}
	if server.Queued() != 1 {
		t.Fatalf("rejected payload queued after peer final: %d", server.Queued())
	}
}

func TestHalfCloseDoesNotBlockOppositeDirectionWithQuota(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if got, err := server.Recv(); err != nil || string(got) != "request" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
	if err := server.Send([]byte("response-1")); err != nil {
		t.Fatalf("opposite direction rejected after half-close: %v", err)
	}
	if err := server.Send([]byte("response-2")); err != nil {
		t.Fatalf("opposite direction has no working quota: %v", err)
	}
	if got, err := client.Recv(); err != nil || string(got) != "response-1" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
	if got, err := client.Recv(); err != nil || string(got) != "response-2" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestHalfCloseDoesNotDropAcceptedMessages(t *testing.T) {
	client, server := quotaPair(t, 2)
	if err := client.Send([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := client.Send([]byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseSend(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"a", "b"} {
		got, err := server.Recv()
		if err != nil || string(got) != want {
			t.Fatalf("recv=%q err=%v want=%s", got, err, want)
		}
	}
	if _, err := server.Recv(); !errors.Is(err, ErrRemoteClosed) {
		t.Fatalf("half-close should end the stream after draining, got %v", err)
	}
}

func TestConcurrentBidirectionalSendsDoNotDeadlock(t *testing.T) {
	client, server := quotaPair(t, 1)
	var wg sync.WaitGroup
	done := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := client.Send([]byte("ping")); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := server.Send([]byte("pong")); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	go func() {
		for i := 0; i < 100; i++ {
			if _, err := client.Recv(); err != nil {
				t.Error(err)
				return
			}
		}
		close(done)
	}()
	go func() {
		for i := 0; i < 100; i++ {
			if _, err := server.Recv(); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wait := make(chan struct{})
	go func() { wg.Wait(); close(wait) }()
	select {
	case <-wait:
	case <-time.After(2 * time.Second):
		t.Fatal("bidirectional exchange deadlocked")
	}
	<-done
}

func TestSendEventsExplainQuotaOutcome(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := client.TrySend([]byte("two")); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("want quota exceeded, got %v", err)
	}
	if _, err := server.Recv(); err != nil {
		t.Fatal(err)
	}
	if err := client.Send([]byte("three")); err != nil {
		t.Fatal(err)
	}

	var kinds []EventKind
	for _, event := range client.Events() {
		if event.Kind >= EventSendBlocked && event.Kind <= EventQuotaReleased {
			kinds = append(kinds, event.Kind)
			if event.Kind == EventSendAccepted && event.QuotaLimit != 1 {
				t.Fatalf("accepted event missing quota limit: %#v", event)
			}
		}
	}
	wanted := []EventKind{
		EventSendAccepted,  // one
		EventSendRejected,  // two (quota)
		EventQuotaReleased, // read of one
		EventSendAccepted,  // three
	}
	if len(kinds) != len(wanted) {
		t.Fatalf("kinds=%v want=%v", kinds, wanted)
	}
	for i := range wanted {
		if kinds[i] != wanted[i] {
			t.Fatalf("kinds=%v want=%v", kinds, wanted)
		}
	}
}

func TestBlockedSendRecordedOnceWithQuotaSnapshot(t *testing.T) {
	client, server := quotaPair(t, 1)
	if err := client.Send([]byte("one")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- client.Send([]byte("two")) }()
	time.Sleep(50 * time.Millisecond)
	server.Cancel("stop")
	<-done

	var blocked, rejected int
	for _, event := range client.Events() {
		switch event.Kind {
		case EventSendBlocked:
			blocked++
			if event.QuotaLimit != 1 || event.Quota != 0 {
				t.Fatalf("blocked snapshot=%#v", event)
			}
		case EventSendRejected:
			rejected++
			if event.Reason == "" {
				t.Fatalf("rejected event has no reason: %#v", event)
			}
		}
	}
	if blocked != 1 || rejected != 1 {
		t.Fatalf("blocked=%d rejected=%d", blocked, rejected)
	}
}
