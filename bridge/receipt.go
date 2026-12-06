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
	var headers, trailers []metadata.MergeSource
	successes := 0
	failures := 0
	details := make(map[string]string)
	for _, receipt := range ordered {
		source := receipt.Branch
		if receipt.Attempt > 0 {
			source += "#" + attemptString(receipt.Attempt)
		}
		headers = append(headers, metadata.MergeSource{Source: source, Bag: receipt.Header, Status: receipt.Status})
		trailers = append(trailers, metadata.MergeSource{Source: source, Bag: receipt.Trailer, Status: receipt.Status})
		if receipt.Success() {
			successes++
			result.Values[receipt.Branch] = append([]byte(nil), receipt.Value...)
		} else {
			failures++
			details[source] = receipt.Status.Error()
		}
	}
	result.Header = metadata.MergeSources(headers, metadata.MergePolicy{})
	result.Trailer = metadata.MergeSources(trailers, metadata.MergePolicy{})
	switch {
	case failures == 0:
		result.Status = protocol.OK()
	case successes > 0:
		result.Status = protocol.Status{Code: protocol.CodePartial, Message: "fan-out partially completed", Details: details}
	default:
		result.Status = protocol.Status{Code: protocol.CodeUnavailable, Message: "fan-out failed", Details: details}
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
