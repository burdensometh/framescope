package call

import (
	"bytes"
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

func TestHeaderDeliveredToPeerBeforeFirstResponse(t *testing.T) {
	client, server, _ := Pair(Options{ID: "client"}, Options{ID: "server"})
	if err := server.AddHeader("content-type", []byte("application/framescope")); err != nil {
		t.Fatal(err)
	}
	if err := server.AddHeader("token-bin", []byte{0x00, 0xff, 0x10}); err != nil {
		t.Fatal(err)
	}
	if err := server.Send([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Recv(); err != nil {
		t.Fatal(err)
	}
	header := client.Header()
	if _, ok := header.First("content-type"); !ok {
		t.Fatalf("client never saw peer header: keys=%v", header.Keys())
	}
	value, ok := header.First("token-bin")
	if !ok || !value.Binary || !bytes.Equal(value.Bytes, []byte{0x00, 0xff, 0x10}) {
		t.Fatalf("binary header altered: %#v ok=%v", value, ok)
	}
}

func TestHeaderViewsMatchAcrossFinal(t *testing.T) {
	client, server, _ := Pair(Options{ID: "client"}, Options{ID: "server"})
	if err := server.AddHeader("meta", []byte("sealed")); err != nil {
		t.Fatal(err)
	}
	if err := server.Send([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Recv(); err != nil {
		t.Fatal(err)
	}
	beforeFirst := client.Header()
	trailer := metadata.NewBuilder(1024)
	_ = trailer.Add("receipt", []byte("done"))
	_, _, _ = server.Complete(protocol.OK(), trailer.Seal())
	final := client.Wait()
	afterFinal := client.Header()
	if !beforeFirst.Equal(afterFinal) {
		t.Fatalf("header view changed at final: %v vs %v", beforeFirst.Keys(), afterFinal.Keys())
	}
	value, ok := afterFinal.First("meta")
	if !ok || string(value.Bytes) != "sealed" {
		t.Fatalf("peer header missing at final: %#v", afterFinal.Keys())
	}
	if _, ok := final.Trailer.First("receipt"); !ok {
		t.Fatalf("trailer lost: %v", final.Trailer.Keys())
	}
	if err := server.AddHeader("late", []byte("x")); !errors.Is(err, metadata.ErrSealed) {
		t.Fatalf("late header write not rejected: %v", err)
	}
}

func TestHeaderDoesNotBlockWhenFinalArrivesFirst(t *testing.T) {
	client, server, _ := Pair(Options{ID: "client"}, Options{ID: "server"})
	_, _, _ = server.Complete(protocol.OK(), metadata.Empty())
	done := make(chan metadata.Bag, 1)
	go func() { done <- client.Header() }()
	select {
	case header := <-done:
		if header.Len() != 0 {
			t.Fatalf("expected empty settled header, got %v", header.Keys())
		}
	case <-time.After(time.Second):
		t.Fatal("Header blocked forever after final")
	}
}

func TestHeaderDoesNotBlockWithoutResponse(t *testing.T) {
	client, _, _ := Pair(Options{ID: "client"}, Options{ID: "server"})
	client.Cancel("abort")
	done := make(chan metadata.Bag, 1)
	go func() { done <- client.Header() }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Header blocked forever on a call with no response")
	}
}
