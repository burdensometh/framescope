package call

import (
	"errors"
	"sync"
	"testing"
	"time"

	"framescope/observe"
)

// TestQuotaReleaseIsIdempotent guards the "same read or a repeated
// notification must not release more than one slot" rule directly at the
// slot boundary.
func TestQuotaReleaseDoesNotDoubleRelease(t *testing.T) {
	client, server, err := Pair(Options{ID: "client", Quota: 1}, Options{ID: "server"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Send([]byte("one")); err != nil {
		t.Fatal(err)
	}
	slot := server.inbound[0].slot
	slot.Release()
	slot.Release() // duplicate notification
	slot.Release() // another duplicate
	if _, outstanding, available := client.Quota(); outstanding != 0 || available != 1 {
		t.Fatalf("outstanding=%d available=%d", outstanding, available)
	}
}

// TestQuotaNeverExceedsLimitUnderContention drives many concurrent senders
// that share a one-slot direction; the invariant is that accepted-but-unread
// messages never exceed the configured quota.
func TestQuotaNeverExceedsLimitUnderContention(t *testing.T) {
	client, server, err := Pair(Options{ID: "client", Quota: 2}, Options{ID: "server"})
	if err != nil {
		t.Fatal(err)
	}
	const senders = 4
	const perSender = 25
	var wg sync.WaitGroup
	wg.Add(senders)
	for i := 0; i < senders; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perSender; j++ {
				if err := client.Send([]byte("m")); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}

	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, outstanding, _ := client.Quota(); outstanding > 2 {
				t.Errorf("outstanding=%d exceeds quota", outstanding)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	received := 0
	for received < senders*perSender {
		if _, err := server.Recv(); err != nil {
			t.Fatalf("recv %d: %v", received, err)
		}
		received++
	}
	close(stop)
	wg.Wait()
	if _, outstanding, available := client.Quota(); outstanding != 0 || available != 2 {
		t.Fatalf("outstanding=%d available=%d", outstanding, available)
	}
}

// TestTrySendRejectionLeavesQueueUntouched covers the non-blocking path: a
// rejected message must not be observable by the peer.
func TestTrySendRejectionLeavesQueueUntouched(t *testing.T) {
	client, server, err := Pair(Options{ID: "client", Quota: 1}, Options{ID: "server"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.TrySend([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err := client.TrySend([]byte("rejected")); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("want quota exceeded, got %v", err)
	}
	if server.Queued() != 1 {
		t.Fatalf("queued=%d want 1", server.Queued())
	}
	got, err := server.Recv()
	if err != nil || string(got) != "ok" {
		t.Fatalf("recv=%q err=%v", got, err)
	}
}

func TestObservedLogExplainsSendDecision(t *testing.T) {
	client, server, err := Pair(Options{ID: "client", Quota: 1}, Options{ID: "server"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Send([]byte("one")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- client.Send([]byte("two")) }()
	time.Sleep(50 * time.Millisecond)
	server.Cancel("stop")
	<-done

	log := observe.NewLog()
	if n := client.AppendToLog(log); n == 0 {
		t.Fatal("no events exported")
	}
	events := log.Events("client")
	var sawBlock, sawReject bool
	for _, event := range events {
		switch event.Kind {
		case observe.KindSendBlocked:
			sawBlock = true
			if event.QuotaLimit != 1 || event.Quota != 0 {
				t.Fatalf("blocked event=%#v", event)
			}
		case observe.KindSendRejected:
			sawReject = true
			if event.Reason == "" {
				t.Fatalf("rejected event has no reason: %#v", event)
			}
		}
	}
	if !sawBlock || !sawReject {
		t.Fatalf("log does not explain the send: %#v", events)
	}
	snap := observe.BuildSnapshot(events)["client"]
	if snap.SendBlocked != 1 || snap.SendRejected != 1 || snap.SendQuotaLimit != 1 {
		t.Fatalf("snapshot=%#v", snap)
	}
}
