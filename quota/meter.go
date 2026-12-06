// Package quota meters how many messages one direction may have accepted by
// its peer but not yet had read. Each accepted message takes exactly one unit
// of credit; the unit is returned only when the receiving side actually hands
// that message to a reader. A meter is used per direction, so the two sides of
// a call never share credit.
package quota

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var (
	// ErrExhausted reports that no credit was available on a non-blocking
	// acquire.
	ErrExhausted = errors.New("quota: exhausted")
	// ErrClosed reports that a waiting acquire was ended by an external done
	// signal before credit became available.
	ErrClosed = errors.New("quota: closed while waiting")
)

// Ticket represents one unit of credit held for an accepted message. Release
// is idempotent: repeated release attempts, or a repeated notification, never
// return credit twice.
type Ticket struct {
	state *ticketState
}

type ticketState struct {
	meter *Meter
	id    uint64
	once  atomic.Bool
}

// Release returns the unit of credit to the meter. It reports whether this
// call released the credit; a second release returns false. The immediate
// callbacks run after the meter has been updated and after it has woken
// waiters; they are used to record the release in the sender's event log.
func (t Ticket) Release(immediate ...func()) bool {
	if t.state == nil || !t.state.once.CompareAndSwap(false, true) {
		return false
	}
	released := t.state.meter.release(t.state.id)
	if released {
		for _, fn := range immediate {
			if fn != nil {
				fn()
			}
		}
	}
	return released
}

// Valid reports whether the ticket refers to a meter.
func (t Ticket) Valid() bool { return t.state != nil }

// Stats is a point-in-time view of the meter.
type Stats struct {
	Limit       int    `json:"limit"`
	Outstanding int    `json:"outstanding"`
	Available   int    `json:"available"`
	Accepted    uint64 `json:"accepted"`
	Released    uint64 `json:"released"`
}

// Meter is safe for concurrent use.
type Meter struct {
	mx          sync.Mutex
	limit       int
	nextID      uint64
	outstanding map[uint64]struct{}
	accepted    uint64
	released    uint64
	wait        chan struct{}
}

// New builds a meter. A limit <= 0 means unlimited: acquisition always
// succeeds and outstanding is still tracked so observations can report it.
func New(limit int) *Meter {
	return &Meter{limit: limit, outstanding: make(map[uint64]struct{}), wait: make(chan struct{})}
}

// Limit returns the configured limit (0 for unlimited).
func (m *Meter) Limit() int {
	m.mx.Lock()
	defer m.mx.Unlock()
	return m.limit
}

// TryAcquire takes one unit of credit without blocking. The returned ticket
// must be released when the message it covers is actually read; if ok is
// false, no state has changed.
func (m *Meter) TryAcquire() (Ticket, bool) {
	ticket, _, ok := m.TryAcquireOrWait()
	return ticket, ok
}

// TryAcquireOrWait is TryAcquire that also returns, on failure, the wait
// channel to select on. Returning the channel under the same lock as the
// availability check closes the lost-wakeup race between "no credit" and
// "start waiting": a release either happens before the check (so the ticket
// would have been granted) or after the channel was captured.
func (m *Meter) TryAcquireOrWait() (Ticket, <-chan struct{}, bool) {
	m.mx.Lock()
	defer m.mx.Unlock()
	if m.limit > 0 && len(m.outstanding) >= m.limit {
		return Ticket{}, m.wait, false
	}
	m.nextID++
	m.accepted++
	ticket := Ticket{state: &ticketState{meter: m, id: m.nextID}}
	m.outstanding[ticket.state.id] = struct{}{}
	return ticket, nil, true
}

// Acquire blocks until one unit of credit is available or the context is
// done. It never returns a ticket and an error at the same time.
func (m *Meter) Acquire(ctx context.Context) (Ticket, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if ticket, ok := m.TryAcquire(); ok {
			return ticket, nil
		}
		wait := m.Wait()
		select {
		case <-ctx.Done():
			return Ticket{}, ctx.Err()
		case <-wait:
		}
	}
}

// AcquireUntil is Acquire with an additional done signal. When done closes
// first, AcquireUntil returns ErrClosed.
func (m *Meter) AcquireUntil(ctx context.Context, done <-chan struct{}) (Ticket, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if ticket, ok := m.TryAcquire(); ok {
			return ticket, nil
		}
		wait := m.Wait()
		select {
		case <-ctx.Done():
			return Ticket{}, ctx.Err()
		case <-done:
			return Ticket{}, ErrClosed
		case <-wait:
		}
	}
}

// Wait returns a channel that is closed when credit is returned. Waiters
// should re-check availability after it fires; a single release may satisfy
// only one waiter.
func (m *Meter) Wait() <-chan struct{} {
	m.mx.Lock()
	defer m.mx.Unlock()
	return m.wait
}

// Wake broadcasts to current waiters without returning any credit. It is used
// when a call reaches a terminal state so blocked senders re-evaluate.
func (m *Meter) Wake() {
	m.mx.Lock()
	defer m.mx.Unlock()
	m.wakeLocked()
}

// Stats returns the current accounting.
func (m *Meter) Stats() Stats {
	m.mx.Lock()
	defer m.mx.Unlock()
	stats := Stats{Limit: m.limit, Outstanding: len(m.outstanding), Accepted: m.accepted, Released: m.released}
	if m.limit > 0 {
		stats.Available = m.limit - stats.Outstanding
		if stats.Available < 0 {
			stats.Available = 0
		}
	} else {
		stats.Available = -1
	}
	return stats
}

func (m *Meter) release(id uint64) bool {
	m.mx.Lock()
	defer m.mx.Unlock()
	if _, ok := m.outstanding[id]; !ok {
		return false
	}
	delete(m.outstanding, id)
	m.released++
	m.wakeLocked()
	return true
}

func (m *Meter) wakeLocked() {
	close(m.wait)
	m.wait = make(chan struct{})
}
