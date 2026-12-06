package quota

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestUnlimitedMeterAlwaysGrants(t *testing.T) {
	m := New(0)
	for i := 0; i < 10; i++ {
		ticket, ok := m.TryAcquire()
		if !ok {
			t.Fatalf("unlimited meter refused %d", i)
		}
		_ = ticket
	}
	if got := m.Stats(); got.Limit != 0 || got.Available != -1 || got.Outstanding != 10 {
		t.Fatalf("stats=%#v", got)
	}
}

func TestTicketReleaseIsIdempotent(t *testing.T) {
	m := New(1)
	ticket, ok := m.TryAcquire()
	if !ok {
		t.Fatal("first acquire failed")
	}
	if _, ok := m.TryAcquire(); ok {
		t.Fatal("second acquire should be refused at limit 1")
	}
	if !ticket.Release() {
		t.Fatal("first release should return credit")
	}
	if ticket.Release() {
		t.Fatal("duplicate release returned credit twice")
	}
	stats := m.Stats()
	if stats.Outstanding != 0 || stats.Available != 1 || stats.Released != 1 {
		t.Fatalf("stats=%#v", stats)
	}
}

func TestAcquireBlocksUntilRelease(t *testing.T) {
	m := New(1)
	if _, ok := m.TryAcquire(); !ok {
		t.Fatal("first acquire failed")
	}
	done := make(chan Ticket, 1)
	go func() {
		ticket, err := m.Acquire(context.Background())
		if err != nil {
			t.Errorf("acquire: %v", err)
			return
		}
		done <- ticket
	}()
	select {
	case <-done:
		t.Fatal("acquire did not block")
	case <-time.After(20 * time.Millisecond):
	}
	if _, ok := m.TryAcquire(); ok {
		t.Fatal("credit should still be held by the first ticket")
	}
}

func TestAcquireWokenByRelease(t *testing.T) {
	m := New(1)
	first, ok := m.TryAcquire()
	if !ok {
		t.Fatal("first acquire failed")
	}
	done := make(chan Ticket, 1)
	go func() {
		ticket, err := m.Acquire(context.Background())
		if err != nil {
			t.Errorf("acquire: %v", err)
			return
		}
		done <- ticket
	}()
	first.Release()
	select {
	case ticket := <-done:
		if !ticket.Valid() {
			t.Fatal("acquire returned an invalid ticket")
		}
		ticket.Release()
	case <-time.After(time.Second):
		t.Fatal("acquire stayed blocked after release")
	}
}

func TestAcquireUntilTerminal(t *testing.T) {
	m := New(1)
	if _, ok := m.TryAcquire(); !ok {
		t.Fatal("first acquire failed")
	}
	done := make(chan struct{})
	close(done)
	_, err := m.AcquireUntil(context.Background(), done)
	if err != ErrClosed {
		t.Fatalf("want ErrClosed, got %v", err)
	}
}

func TestAcquireRespectsContext(t *testing.T) {
	m := New(1)
	if _, ok := m.TryAcquire(); !ok {
		t.Fatal("first acquire failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.Acquire(ctx); err != context.Canceled {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}

func TestWakeReleasesNoCreditButRechecks(t *testing.T) {
	m := New(1)
	if _, ok := m.TryAcquire(); !ok {
		t.Fatal("first acquire failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := m.Acquire(ctx)
		done <- err
	}()
	time.Sleep(10 * time.Millisecond)
	m.Wake()
	select {
	case err := <-done:
		// A bare wake must not grant credit; the goroutine should still be
		// waiting for a real release. Reaching done with nil means the wake was
		// mistaken for a release.
		if err == nil {
			t.Fatal("bare wake granted credit")
		}
	case <-time.After(20 * time.Millisecond):
		if stats := m.Stats(); stats.Outstanding != 1 {
			t.Fatalf("bare wake changed accounting: %#v", stats)
		}
	}
}

func TestConcurrentAcquireReleaseKeepsInvariant(t *testing.T) {
	m := New(2)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ticket, err := m.Acquire(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				ticket.Release()
			}
		}()
	}
	watcher := make(chan struct{})
	go func() {
		for {
			select {
			case <-watcher:
				return
			default:
			}
			if stats := m.Stats(); stats.Outstanding > 2 {
				t.Error("outstanding exceeded limit")
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(watcher)
	if stats := m.Stats(); stats.Outstanding != 0 || stats.Available != 2 {
		t.Fatalf("stats=%#v", stats)
	}
}
