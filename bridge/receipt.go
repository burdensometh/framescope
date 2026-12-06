package bridge

import (
	"sort"
	"time"

	"framescope/metadata"
	"framescope/protocol"
)

type Receipt struct {
	Branch    string
	Attempt   protocol.Attempt
	Started   time.Time
	Finished  time.Time
	Value     []byte
	Header    metadata.Bag
	Trailer   metadata.Bag
	Status    protocol.Status
	Committed bool
	// Cause is the causal-chain identifier for a failed branch. Successful
	// branches leave it empty. It matches the winner's Final.Receipt.ID and
	// the observe log entry for the same cancellation.
	Cause protocol.CauseID
	// Receipt is the full structured receipt. It carries only the cause
	// fields; policy-controlled metadata is never copied into it.
	Receipt protocol.CauseReceipt
}

func (r Receipt) Success() bool { return r.Status.Success() }

func (r Receipt) Clone() Receipt {
	out := r
	out.Value = append([]byte(nil), r.Value...)
	out.Status = r.Status.Clone()
	out.Header = cloneBag(r.Header)
	out.Trailer = cloneBag(r.Trailer)
	return out
}

// WithCause attaches a structured receipt to a failed branch.
func (r Receipt) WithCause(receipt protocol.CauseReceipt) Receipt {
	out := r.Clone()
	out.Receipt = receipt.Normalize()
	out.Cause = out.Receipt.ID
	return out
}

func cloneBag(in metadata.Bag) metadata.Bag {
	b := metadata.NewBuilder(in.Size() + 1)
	for _, entry := range in.Entries() {
		_ = b.Add(entry.Key, entry.Value)
	}
	return b.Seal()
}

type Result struct {
	Receipts []Receipt
	Values   map[string][]byte
	Header   metadata.Merged
	Trailer  metadata.Merged
	Status   protocol.Status
	// Cause is the causal-chain identifier for a failed fan-out. When several
	// branches failed, it names the first failure in stable branch order, so
	// the same input always yields the same identifier.
	Cause protocol.CauseID
}

func Aggregate(receipts []Receipt) Result {
	ordered := make([]Receipt, len(receipts))
	for i := range receipts {
		ordered[i] = receipts[i].Clone()
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Branch == ordered[j].Branch {
			return ordered[i].Attempt < ordered[j].Attempt
		}
		return ordered[i].Branch < ordered[j].Branch
	})
	result := Result{Receipts: ordered, Values: make(map[string][]byte)}
	var headers, trailers []metadata.SourceBag
	successes := 0
	failures := 0
	details := make(map[string]string)
	for _, receipt := range ordered {
		source := receipt.Branch
		if receipt.Attempt > 0 {
			source += "#" + attemptString(receipt.Attempt)
		}
		headers = append(headers, metadata.SourceBag{Source: source, Bag: receipt.Header})
		trailers = append(trailers, metadata.SourceBag{Source: source, Bag: receipt.Trailer})
		if receipt.Success() {
			successes++
			result.Values[receipt.Branch] = append([]byte(nil), receipt.Value...)
		} else {
			failures++
			details[source] = receipt.Status.Error()
		}
	}
	result.Header = metadata.MergeStable(headers)
	result.Trailer = metadata.MergeStable(trailers)
	switch {
	case failures == 0:
		result.Status = protocol.OK()
	case successes > 0:
		result.Status = protocol.Status{Code: protocol.CodePartial, Message: "fan-out partially completed", Details: details}
	default:
		result.Status = protocol.Status{Code: protocol.CodeUnavailable, Message: "fan-out failed", Details: details}
	}
	if failures > 0 {
		for _, receipt := range ordered {
			if !receipt.Success() && receipt.Cause != "" {
				result.Cause = receipt.Cause
				break
			}
		}
	}
	return result
}

func attemptString(a protocol.Attempt) string {
	if a == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for a > 0 {
		i--
		buf[i] = byte('0' + a%10)
		a /= 10
	}
	return string(buf[i:])
}
