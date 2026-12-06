package metadata

import (
	"bytes"
	"errors"
	"sort"

	"framescope/protocol"
)

// SourceBag is one downstream's metadata paired with a stable source name.
type SourceBag struct {
	Source string
	Bag    Bag
}

// MergeSource is a source-aware merge input: metadata plus the outcome of the
// source. A zero Status (or an OK status) marks a successful source. Any other
// status marks the source as failed: its values are retained so the merge stays
// auditable, but they cannot win single-value selection unless the caller
// explicitly allows failed values.
type MergeSource struct {
	Source string
	Bag    Bag
	Status protocol.Status
}

// Failed reports whether the source produced a non-zero, non-OK status.
func (s MergeSource) Failed() bool { return !s.Status.IsZero() && !s.Status.Success() }

// ProvenanceValue is one observed value together with the source that supplied
// it. Value is copied verbatim: binary values are never transcoded.
type ProvenanceValue struct {
	Source  string
	Value   Value
	Trusted bool
	Failed  bool
}

// SourceAudit records the outcome of one merge input, including sources that
// failed or contributed no values at all. Entries follow the same stable order
// as provenance, so audit output never depends on completion order.
type SourceAudit struct {
	Source  string
	Trusted bool
	Failed  bool
	Status  protocol.Status
	Values  int
}

// MergePolicy controls source-aware merging. The zero value behaves exactly
// like MergeStable: every source is equally trusted and provenance is ordered
// by source name.
type MergePolicy struct {
	// Preferred lists source names from highest to lowest trust. Sources not
	// listed rank below every preferred source and are marked untrusted.
	// Duplicate entries keep their first position.
	Preferred []string
}

// ConflictPolicy decides how a single value is chosen when eligible sources
// disagree about a key.
type ConflictPolicy uint8

const (
	// FirstWins selects the first eligible value in stable provenance order,
	// which means the most trusted successful source wins.
	FirstWins ConflictPolicy = iota
	// LastWins selects the last eligible value in stable provenance order.
	LastWins
	// RejectConflict fails with ErrConflict when eligible sources disagree.
	RejectConflict
)

// SelectionPolicy selects one value per key from a Merged result.
type SelectionPolicy struct {
	// Conflict controls how disagreement between eligible sources is handled.
	// The zero value is FirstWins.
	Conflict ConflictPolicy
	// AllowFailed permits values from failed sources to be selected when no
	// successful source supplied the key. Failed values remain visible in the
	// provenance and audit either way.
	AllowFailed bool
}

// ErrConflict is returned by Select and Resolve when RejectConflict is set and
// eligible sources supplied different values for the same key.
var ErrConflict = errors.New("metadata: conflicting merged values")

// Merged is the deterministic, source-aware result of merging downstream
// metadata.
//
// Values preserves one entry per observed value in stable order. Sources is an
// audit trail with one entry per input, including sources that failed or had no
// values. Policy is the merge policy that produced the result and is used by
// Select to interpret Trusted ranks.
type Merged struct {
	Values  map[string][]ProvenanceValue
	Sources []SourceAudit
	Policy  MergePolicy
}

// MergeStable keeps each value and its source. Sources and keys are sorted so
// completion order never leaks into the externally visible result.
//
// It is the legacy, outcome-agnostic entry point; every source is treated as
// successful and equally trusted. New callers that need failure attribution or
// trust ordering should use MergeSources or MergeWithPolicy.
func MergeStable(inputs []SourceBag) Merged {
	sources := make([]MergeSource, len(inputs))
	for i, input := range inputs {
		sources[i] = MergeSource{Source: input.Source, Bag: input.Bag}
	}
	return MergeSources(sources, MergePolicy{})
}

// MergeWithPolicy merges source bags under a policy. All sources are treated as
// successful.
func MergeWithPolicy(inputs []SourceBag, policy MergePolicy) Merged {
	sources := make([]MergeSource, len(inputs))
	for i, input := range inputs {
		sources[i] = MergeSource{Source: input.Source, Bag: input.Bag}
	}
	return MergeSources(sources, policy)
}

// MergeSources merges metadata while retaining source provenance, trust rank and
// per-source failure outcomes. The result order is stable: it depends only on
// trust rank and source name, never on the order in which sources completed.
func MergeSources(inputs []MergeSource, policy MergePolicy) Merged {
	preferred := append([]string(nil), policy.Preferred...)
	rank := make(map[string]int, len(preferred))
	for i, name := range preferred {
		if _, ok := rank[name]; !ok {
			rank[name] = i
		}
	}
	unranked := len(preferred)

	ordered := append([]MergeSource(nil), inputs...)
	sort.SliceStable(ordered, func(i, j int) bool {
		ri := sourceRank(rank, unranked, ordered[i].Source)
		rj := sourceRank(rank, unranked, ordered[j].Source)
		if ri != rj {
			return ri < rj
		}
		return ordered[i].Source < ordered[j].Source
	})

	out := Merged{
		Values:  make(map[string][]ProvenanceValue, len(ordered)),
		Sources: make([]SourceAudit, 0, len(ordered)),
		Policy:  MergePolicy{Preferred: preferred},
	}
	for _, input := range ordered {
		rankOf := sourceRank(rank, unranked, input.Source)
		trusted := unranked == 0 || rankOf < unranked
		failed := input.Failed()
		status := input.Status.Clone()
		if status.IsZero() {
			// A zero status carries the same meaning as OK; normalizing it
			// keeps the audit trail unambiguous for legacy inputs.
			status = protocol.OK()
		}
		values := 0
		for _, key := range input.Bag.Keys() {
			// Value clones preserve the Binary flag and copy the bytes as-is;
			// no textual conversion happens anywhere in the merge.
			for _, value := range input.Bag.Get(key) {
				out.Values[key] = append(out.Values[key], ProvenanceValue{
					Source:  input.Source,
					Value:   value,
					Trusted: trusted,
					Failed:  failed,
				})
				values++
			}
		}
		out.Sources = append(out.Sources, SourceAudit{
			Source:  input.Source,
			Trusted: trusted,
			Failed:  failed,
			Status:  status,
			Values:  values,
		})
	}
	return out
}

func sourceRank(rank map[string]int, unranked int, source string) int {
	if r, ok := rank[source]; ok {
		return r
	}
	return unranked
}

func (m Merged) Keys() []string {
	keys := make([]string, 0, len(m.Values))
	for key := range m.Values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// FailedSources returns the audit entries for failed sources in stable order.
func (m Merged) FailedSources() []SourceAudit {
	var out []SourceAudit
	for _, audit := range m.Sources {
		if audit.Failed {
			out = append(out, audit)
		}
	}
	return out
}

// Select chooses a single value for key according to policy.
//
// Eligible values are the trusted successful values if any exist, otherwise the
// untrusted successful values, otherwise (only when AllowFailed is set) the
// values from failed sources. Because provenance is already in stable trust
// order, FirstWins and LastWins are deterministic regardless of completion
// order. A missing key is reported as ok=false with no error.
func (m Merged) Select(key string, policy SelectionPolicy) (Value, bool, error) {
	values := m.Values[normalize(key)]
	if len(values) == 0 {
		return Value{}, false, nil
	}

	eligible := make([]ProvenanceValue, 0, len(values))
	for _, pv := range values {
		if pv.Trusted && !pv.Failed {
			eligible = append(eligible, pv)
		}
	}
	if len(eligible) == 0 {
		for _, pv := range values {
			if !pv.Failed {
				eligible = append(eligible, pv)
			}
		}
	}
	if len(eligible) == 0 {
		if !policy.AllowFailed {
			return Value{}, false, nil
		}
		eligible = append(eligible, values...)
	}

	switch policy.Conflict {
	case LastWins:
		return eligible[len(eligible)-1].Value.Clone(), true, nil
	case RejectConflict:
		first := eligible[0].Value
		for _, pv := range eligible[1:] {
			if valueConflict(first, pv.Value) {
				return Value{}, false, ErrConflict
			}
		}
		return first.Clone(), true, nil
	default: // FirstWins and any zero value
		return eligible[0].Value.Clone(), true, nil
	}
}

// Resolve selects one value per key according to policy and returns a sealed
// Bag. Keys with no eligible value are skipped; conflicting keys fail with
// ErrConflict. Binary values keep their bytes and Binary flag.
func (m Merged) Resolve(policy SelectionPolicy) (Bag, error) {
	limit := 0
	for _, key := range m.Keys() {
		for _, pv := range m.Values[key] {
			limit += len(key) + len(pv.Value.Bytes)
		}
	}
	b := NewBuilder(limit + 1024)
	for _, key := range m.Keys() {
		value, ok, err := m.Select(key, policy)
		if err != nil {
			return Bag{}, err
		}
		if !ok {
			continue
		}
		if err := b.AddValue(key, value); err != nil {
			return Bag{}, err
		}
	}
	return b.Seal(), nil
}

func valueConflict(left, right Value) bool {
	return left.Binary != right.Binary || !bytes.Equal(left.Bytes, right.Bytes)
}

// Equal compares observed values and their sources. It deliberately ignores
// policy and failure outcomes so legacy MergeStable comparisons keep their
// original meaning; inspect Sources directly for audit differences.
func (m Merged) Equal(other Merged) bool {
	if len(m.Values) != len(other.Values) {
		return false
	}
	for key, left := range m.Values {
		right := other.Values[key]
		if len(left) != len(right) {
			return false
		}
		for i := range left {
			if left[i].Source != right[i].Source || left[i].Value.Binary != right[i].Value.Binary || !bytes.Equal(left[i].Value.Bytes, right[i].Value.Bytes) {
				return false
			}
		}
	}
	return true
}
