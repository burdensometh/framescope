package call

import (
	"framescope/observe"
	"framescope/protocol"
)

// EventToObserve converts one call event into the observation schema. It
// preserves the quota snapshot and the rejection reason so a log consumer can
// explain every blocking and send verdict without reading call internals.
func EventToObserve(id, parent protocol.CallID, event Event) observe.Event {
	out := observe.Event{
		Version:     2,
		Call:        id,
		Parent:      parent,
		Sequence:    event.Sequence,
		At:          event.At,
		Kind:        observe.Kind(event.Kind.String()),
		Status:      event.Status.Clone(),
		Labels:      cloneLabels(event.Labels),
		Bytes:       event.Size,
		QuotaLimit:  event.QuotaLimit,
		Outstanding: event.Outstanding,
		Quota:       event.Quota,
		Reason:      event.Reason,
	}
	return out
}

// EventsObserved returns this call's event log in the observation schema.
func (c *Call) EventsObserved() []observe.Event {
	events := c.Events()
	out := make([]observe.Event, 0, len(events))
	for _, event := range events {
		out = append(out, EventToObserve(c.ID(), c.ParentID(), event))
	}
	return out
}

// AppendToLog copies the call's current event log into log. It is a one-shot
// snapshot, not a subscription.
func (c *Call) AppendToLog(log *observe.Log) int {
	events := c.EventsObserved()
	count := 0
	for _, event := range events {
		if log.Append(event) {
			count++
		}
	}
	return count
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
