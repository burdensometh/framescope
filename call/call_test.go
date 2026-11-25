package call

import (
	"errors"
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
