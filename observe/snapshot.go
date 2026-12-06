package observe

import (
	"sort"

	"framescope/protocol"
)

type CallSnapshot struct {
	Call         protocol.CallID `json:"call"`
	Parent       protocol.CallID `json:"parent,omitempty"`
	Opened       bool            `json:"opened"`
	HalfClosed   bool            `json:"half_closed"`
	MessageBytes int             `json:"message_bytes"`
	Messages     int             `json:"messages"`
	Final        protocol.Status `json:"final,omitempty"`
	FinalCause   string          `json:"final_cause,omitempty"`
	// CauseID and RootCause let a snapshot join the winning final to the
	// failed branch receipts and log events of the same chain.
	CauseID      protocol.CauseID   `json:"cause_id,omitempty"`
	RootCause    protocol.CauseKind `json:"root_cause,omitempty"`
	LastSequence uint64             `json:"last_sequence"`
}

func BuildSnapshot(events []Event) map[protocol.CallID]CallSnapshot {
	copyEvents := append([]Event(nil), events...)
	sort.SliceStable(copyEvents, func(i, j int) bool {
		if copyEvents[i].Call == copyEvents[j].Call {
			return copyEvents[i].Sequence < copyEvents[j].Sequence
		}
		return copyEvents[i].Call < copyEvents[j].Call
	})
	out := make(map[protocol.CallID]CallSnapshot)
	for _, event := range copyEvents {
		snap := out[event.Call]
		if event.Sequence <= snap.LastSequence {
			continue
		}
		snap.Call = event.Call
		if event.Parent != "" {
			snap.Parent = event.Parent
		}
		snap.LastSequence = event.Sequence
		switch event.Kind {
		case KindOpen:
			snap.Opened = true
		case KindMessage:
			snap.Messages++
			snap.MessageBytes += event.Bytes
		case KindHalfClose:
			snap.HalfClosed = true
		case KindFinal:
			snap.Final = event.Status.Clone()
			snap.FinalCause = event.Labels["cause"]
			if snap.FinalCause == "" && event.Root.Valid() {
				snap.FinalCause = event.Root.String()
			}
			snap.CauseID = event.Cause
			snap.RootCause = event.Root
		}
		out[event.Call] = snap
	}
	return out
}
