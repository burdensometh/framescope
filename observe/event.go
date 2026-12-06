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

	// Send-side verdicts. Blocked is emitted once per Send that has to wait for
	// quota; Accepted/Rejected carry the outcome. QuotaReleased is emitted on
	// the sender when the peer actually reads a previously accepted message.
	KindSendBlocked   Kind = "send-blocked"
	KindSendAccepted  Kind = "send-accepted"
	KindSendRejected  Kind = "send-rejected"
	KindQuotaReleased Kind = "quota-released"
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

	// Quota snapshot. QuotaLimit is the direction's configured limit (0 =
	// unlimited). Outstanding counts accepted messages the peer has not read.
	// Quota is the remaining send slots, or -1 when unlimited. These fields
	// make a blocking or rejection decision explainable from the log alone.
	QuotaLimit  int    `json:"quota_limit"`
	Outstanding int    `json:"outstanding"`
	Quota       int    `json:"quota"`
	Reason      string `json:"reason,omitempty"`
}

func (e Event) Clone() Event {
	out := e
	out.Status = e.Status.Clone()
	if e.Labels != nil {
		out.Labels = make(map[string]string, len(e.Labels))
		for key, value := range e.Labels {
			out.Labels[key] = value
		}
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
