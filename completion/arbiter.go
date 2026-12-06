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

type Cause uint8

const (
	CauseRemote Cause = iota + 1
	CauseLocalCancel
	CauseParentCancel
	CauseDeadline
	CauseTransport
)

func (c Cause) String() string {
	switch c {
	case CauseRemote:
		return "remote"
	case CauseLocalCancel:
		return "local-cancel"
	case CauseParentCancel:
		return "parent-cancel"
	case CauseDeadline:
		return "deadline"
	case CauseTransport:
		return "transport"
	default:
		return "unknown"
	}
}

type Final struct {
	Status    protocol.Status
	Trailer   metadata.Bag
	Cause     Cause
	Committed time.Time
	Sequence  uint64
	// TrailerSources is the audit trail of the merge that produced Trailer.
	// It records which downstream branch supplied each trailer value and
	// whether that branch failed, so a partial merge remains attributable.
	TrailerSources []metadata.SourceAudit
}

func (f Final) Clone() Final {
	return Final{Status: f.Status.Clone(), Trailer: cloneBag(f.Trailer), Cause: f.Cause, Committed: f.Committed, Sequence: f.Sequence, TrailerSources: cloneAudit(f.TrailerSources)}
}

func cloneAudit(in []metadata.SourceAudit) []metadata.SourceAudit {
	if in == nil {
		return nil
	}
	out := make([]metadata.SourceAudit, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].Status = in[i].Status.Clone()
	}
	return out
}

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
	if status.IsZero() {
		return Final{}, false, ErrInvalidFinal
	}
	a.mu.Lock()
	if a.set {
		final := a.final.Clone()
		a.mu.Unlock()
		return final, false, nil
	}
	a.nextSeq++
	final := Final{Status: status.Clone(), Trailer: cloneBag(trailer), Cause: cause, Committed: at, Sequence: a.nextSeq}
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
