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
	// Factual is the plain three-way aggregation of the receipts alone:
	// OK when every receipt succeeded, PARTIAL for a mixed set, otherwise
	// the representative fan-out failure. Aggregate always populates it.
	// When a Policy is applied through AggregateWith/RunAllWithPolicy,
	// Status becomes the contract verdict while Factual preserves the
	// raw mix so a threshold failure can never erase the partial facts.
	Factual protocol.Status
	// Contract is the verdict of the aggregation policy applied to the
	// complete receipt set. It is nil for plain Aggregate/RunAll.
	Contract *ContractVerdict
}

// ContractVerdict is the evaluated outcome of a composable aggregation Policy.
type ContractVerdict struct {
	// Name identifies the root policy (for example "all-of").
	Name string
	// Met reports whether every clause of the contract held.
	Met bool
	// Decision is the full, stable decision tree including child clauses.
	Decision Decision
}

// Met reports whether the result satisfied its aggregation contract. A
// result without a policy has no contract and reports false.
func (r Result) ContractMet() bool { return r.Contract != nil && r.Contract.Met }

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
	case len(ordered) == 0:
		// An empty fan-out has no facts to aggregate. Treat it as an
		// invalid call rather than vacuous all-success so callers never
		// mistake "no branches submitted" for a completed fan-out.
		result.Status = protocol.ErrorStatus(protocol.CodeInvalidArgument, "fan-out: no branches")
	case failures == 0:
		result.Status = protocol.OK()
	case successes > 0:
		result.Status = protocol.Status{Code: protocol.CodePartial, Message: "fan-out partially completed", Details: details}
	default:
		result.Status = protocol.Status{Code: protocol.CodeUnavailable, Message: "fan-out failed", Details: details}
	}
	result.Factual = result.Status.Clone()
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
