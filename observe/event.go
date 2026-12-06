package observe

import (
	"sort"
	"sync"
	"time"

	"framescope/protocol"
)

type Kind string

const (
	KindOpen       Kind = "open"
	KindHeader     Kind = "header"
	KindMessage    Kind = "message"
	KindHalfClose  Kind = "half-close"
	KindCancel     Kind = "cancel"
	KindDeadline   Kind = "deadline"
	KindTrailer    Kind = "trailer"
	KindFinal      Kind = "final"
	KindChildOpen  Kind = "child-open"
	KindChildFinal Kind = "child-final"
)

type Event struct {
	Version  int               `json:"version"`
	Call     protocol.CallID   `json:"call"`
	Parent   protocol.CallID   `json:"parent,omitempty"`
	Sequence uint64            `json:"sequence"`
	At       time.Time         `json:"at"`
	Kind     Kind              `json:"kind"`
	Status   protocol.Status   `json:"status,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
	Bytes    int               `json:"bytes,omitempty"`
	// Cause is the causal-chain identifier shared with the winning final and
	// with any bridge failure branch produced from the same receipt. It is
	// opaque to observers and carries no policy-controlled metadata.
	Cause protocol.CauseID `json:"cause,omitempty"`
	// Root names the originating reason, so an observer can tell a local
	// cancel from an ancestor cancel even when Cause alone is not resolvable.
	Root protocol.CauseKind `json:"root,omitempty"`
}

func (e Event) Clone() Event {
	out := e
	out.Status = e.Status.Clone()
	out.Labels = cloneLabels(e.Labels)
	return out
}

func cloneLabels(labels map[string]string) map[string]string {
	if labels == nil {
		return nil
	}
	out := make(map[string]string, len(labels))
	for key, value := range labels {
		out[key] = value
	}
	return out
}

type Log struct {
	mu      sync.RWMutex
	events  []Event
	lastSeq map[protocol.CallID]uint64
	final   map[protocol.CallID]uint64
	watch   map[uint64]func(Event)
	nextID  uint64
}

func NewLog() *Log {
	return &Log{lastSeq: make(map[protocol.CallID]uint64), final: make(map[protocol.CallID]uint64), watch: make(map[uint64]func(Event))}
}

func (l *Log) Append(event Event) bool {
	l.mu.Lock()
	if event.Version == 0 {
		event.Version = 2
	}
	last := l.lastSeq[event.Call]
	if event.Sequence == 0 {
		event.Sequence = last + 1
	}
	if event.Sequence <= last {
		l.mu.Unlock()
		return false
	}
	if finalSeq := l.final[event.Call]; finalSeq != 0 {
		l.mu.Unlock()
		return false
	}
	if event.Kind == KindFinal {
		l.final[event.Call] = event.Sequence
	}
	l.lastSeq[event.Call] = event.Sequence
	l.events = append(l.events, event.Clone())
	watchers := make([]func(Event), 0, len(l.watch))
	for _, watcher := range l.watch {
		watchers = append(watchers, watcher)
	}
	l.mu.Unlock()
	for _, watcher := range watchers {
		watcher(event.Clone())
	}
	return true
}

func (l *Log) Events(call protocol.CallID) []Event {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var out []Event
	for _, event := range l.events {
		if call == "" || event.Call == call {
			out = append(out, event.Clone())
		}
	}
	return out
}

func (l *Log) Calls() []protocol.CallID {
	l.mu.RLock()
	defer l.mu.RUnlock()
	set := make(map[protocol.CallID]struct{})
	for _, event := range l.events {
		set[event.Call] = struct{}{}
	}
	out := make([]protocol.CallID, 0, len(set))
	for call := range set {
		out = append(out, call)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (l *Log) Watch(fn func(Event)) func() {
	if fn == nil {
		return func() {}
	}
	l.mu.Lock()
	l.nextID++
	id := l.nextID
	l.watch[id] = fn
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		delete(l.watch, id)
		l.mu.Unlock()
	}
}
