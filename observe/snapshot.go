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
	LastSequence uint64          `json:"last_sequence"`

	// Send-side accounting reconstructed from the event stream.
	SendQuotaLimit int    `json:"send_quota_limit"`
	SendAccepted   int    `json:"send_accepted"`
	SendRejected   int    `json:"send_rejected"`
	SendBlocked    int    `json:"send_blocked"`
	QuotaReleased  int    `json:"quota_released"`
	Outstanding    int    `json:"outstanding"`
	QuotaAvailable int    `json:"quota_available"`
	LastSendReason string `json:"last_send_reason,omitempty"`
	LastSend       Kind   `json:"last_send,omitempty"`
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
		case KindSendBlocked:
			snap.SendBlocked++
			snap.observeSend(event)
		case KindSendAccepted:
			snap.SendAccepted++
			snap.observeSend(event)
		case KindSendRejected:
			snap.SendRejected++
			snap.observeSend(event)
		case KindQuotaReleased:
			snap.QuotaReleased++
			snap.observeSend(event)
		case KindFinal:
			snap.Final = event.Status.Clone()
			snap.FinalCause = event.Labels["cause"]
		}
		out[event.Call] = snap
	}
	return out
}

// observeSend folds a send-side event into the snapshot. The event's quota
// fields are authoritative for the moment they were recorded; the counters
// make the sequence of block/accept/reject/release decisions readable.
func (s *CallSnapshot) observeSend(event Event) {
	s.SendQuotaLimit = event.QuotaLimit
	s.Outstanding = event.Outstanding
	s.QuotaAvailable = event.Quota
	s.LastSend = event.Kind
	s.LastSendReason = event.Reason
}
