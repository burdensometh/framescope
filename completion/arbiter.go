package completion

import (
	"errors"
	"sync"
	"time"

	"framescope/metadata"
	"framescope/protocol"
)

var (
	ErrAlreadyFinal = errors.New("completion: final status already committed")
	ErrInvalidFinal = errors.New("completion: invalid final status")
)

// Cause is the immediate-reason enumeration. It lives in protocol so frames,
// receipts, final statuses and observe events share one vocabulary.
type Cause = protocol.CauseKind

const (
	CauseRemote       = protocol.CauseRemote
	CauseLocalCancel  = protocol.CauseLocalCancel
	CauseParentCancel = protocol.CauseParentCancel
	CauseDeadline     = protocol.CauseDeadline
	CauseTransport    = protocol.CauseTransport
)

type Final struct {
	Status    protocol.Status
	Trailer   metadata.Bag
	Cause     Cause
	Receipt   protocol.CauseReceipt
	Committed time.Time
	Sequence  uint64
}

func (f Final) Clone() Final {
	return Final{Status: f.Status.Clone(), Trailer: cloneBag(f.Trailer), Cause: f.Cause, Receipt: f.Receipt, Committed: f.Committed, Sequence: f.Sequence}
}

// CauseID returns the causal-chain identifier, or "" for finals that were not
// produced through a receipt (for example a plain remote success).
func (f Final) CauseID() protocol.CauseID { return f.Receipt.ID }

func cloneBag(in metadata.Bag) metadata.Bag {
	b := metadata.NewBuilder(in.Size() + 1)
	for _, entry := range in.Entries() {
		_ = b.Add(entry.Key, entry.Value)
	}
	return b.Seal()
}

// Arbiter commits the first valid final fact. A later deadline or cancellation
// cannot overwrite a success already made visible by the remote peer.
type Arbiter struct {
	mu       sync.Mutex
	done     chan struct{}
	final    Final
	set      bool
	nextSeq  uint64
	watchers map[uint64]func(Final)
	nextID   uint64
}

func NewArbiter() *Arbiter {
	return &Arbiter{done: make(chan struct{}), watchers: make(map[uint64]func(Final))}
}

func (a *Arbiter) Done() <-chan struct{} { return a.done }

func (a *Arbiter) TryCommit(status protocol.Status, trailer metadata.Bag, cause Cause, at time.Time) (Final, bool, error) {
	return a.TryCommitReceipt(status, trailer, cause, protocol.CauseReceipt{}, at)
}

// TryCommitReceipt is TryCommit with an explicit causal receipt. The first
// valid final still wins; the receipt describes the winning branch only.
func (a *Arbiter) TryCommitReceipt(status protocol.Status, trailer metadata.Bag, cause Cause, receipt protocol.CauseReceipt, at time.Time) (Final, bool, error) {
	if status.IsZero() {
		return Final{}, false, ErrInvalidFinal
	}
	if receipt.ID != "" {
		if err := receipt.Validate(); err != nil {
			return Final{}, false, err
		}
	}
	a.mu.Lock()
	if a.set {
		final := a.final.Clone()
		a.mu.Unlock()
		return final, false, nil
	}
	a.nextSeq++
	final := Final{Status: status.Clone(), Trailer: cloneBag(trailer), Cause: cause, Receipt: receipt, Committed: at, Sequence: a.nextSeq}
	a.final = final
	a.set = true
	watchers := make([]func(Final), 0, len(a.watchers))
	for _, watcher := range a.watchers {
		watchers = append(watchers, watcher)
	}
	close(a.done)
	a.mu.Unlock()
	for _, watcher := range watchers {
		watcher(final.Clone())
	}
	return final.Clone(), true, nil
}

func (a *Arbiter) Snapshot() (Final, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.set {
		return Final{}, false
	}
	return a.final.Clone(), true
}

func (a *Arbiter) Wait() Final {
	<-a.done
	final, _ := a.Snapshot()
	return final
}

func (a *Arbiter) Watch(fn func(Final)) func() {
	if fn == nil {
		return func() {}
	}
	a.mu.Lock()
	if a.set {
		final := a.final.Clone()
		a.mu.Unlock()
		fn(final)
		return func() {}
	}
	a.nextID++
	id := a.nextID
	a.watchers[id] = fn
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		delete(a.watchers, id)
		a.mu.Unlock()
	}
}
