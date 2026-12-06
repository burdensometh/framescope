package observe

import (
	"framescope/completion"
	"framescope/protocol"
)

// FinalEvent builds the observe log entry for a committed final. The log,
// the winning completion.Final and any bridge failure branch produced from
// the same receipt therefore expose one Cause identifier. Labels are copied,
// never shared with the caller.
func FinalEvent(callID, parent protocol.CallID, final completion.Final, kind Kind) Event {
	labels := final.Status.Details
	if final.Receipt.ID != "" {
		merged := make(map[string]string, len(labels)+1)
		for key, value := range labels {
			merged[key] = value
		}
		merged["cause"] = final.Receipt.Direct.String()
		if _, ok := merged["root_cause"]; !ok && final.Receipt.Root.Valid() {
			merged["root_cause"] = final.Receipt.Root.String()
		}
		labels = merged
	}
	return Event{
		Version: 2,
		Call:    callID,
		Parent:  parent,
		At:      final.Committed,
		Kind:    kind,
		Status:  final.Status.Clone(),
		Labels:  cloneLabels(labels),
		Cause:   final.Receipt.ID,
		Root:    final.Receipt.Root,
		Bytes:   final.Trailer.Size(),
	}
}
