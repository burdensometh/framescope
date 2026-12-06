package metadata

import (
	"bytes"
	"sort"
)

type SourceBag struct {
	Source string
	Bag    Bag
}

type ProvenanceValue struct {
	Source string
	Value  Value
}

type Merged struct {
	Values map[string][]ProvenanceValue
}

// MergeStable keeps each value and its source. Sources and keys are sorted so
// completion order never leaks into the externally visible result.
//
// The returned Values carry independent payload copies: callers may mutate
// them without affecting the source Bags or any other merged view.
func MergeStable(inputs []SourceBag) Merged {
	copyInputs := append([]SourceBag(nil), inputs...)
	sort.SliceStable(copyInputs, func(i, j int) bool { return copyInputs[i].Source < copyInputs[j].Source })
	out := Merged{Values: make(map[string][]ProvenanceValue)}
	for _, input := range copyInputs {
		for _, key := range input.Bag.Keys() {
			// Get clones each payload so the exposed result cannot alias a Bag.
			for _, value := range input.Bag.Get(key) {
				out.Values[key] = append(out.Values[key], ProvenanceValue{Source: input.Source, Value: value})
			}
		}
	}
	return out
}

// mergeStableShared is the copy-free counterpart of MergeStable. The payloads
// in the result are the source Bags' own, read-only bytes; it must only be
// used when the result stays inside the package and never escapes to a caller
// that could mutate it. Source ordering and value sequence are identical to
// MergeStable.
func mergeStableShared(inputs []SourceBag) Merged {
	copyInputs := append([]SourceBag(nil), inputs...)
	sort.SliceStable(copyInputs, func(i, j int) bool { return copyInputs[i].Source < copyInputs[j].Source })
	out := Merged{Values: make(map[string][]ProvenanceValue)}
	for _, input := range copyInputs {
		input.Bag.forEach(func(key string, vals []Value) {
			for _, value := range vals {
				out.Values[key] = append(out.Values[key], ProvenanceValue{Source: input.Source, Value: value})
			}
		})
	}
	return out
}

// MergeBagsInto folds the inputs into dst in MergeStable's stable source order
// (sources sorted, then each Bag's sorted keys and per-key value order) without
// copying payload bytes. Every appended Value already belongs to an immutable
// Bag, so sharing it preserves the immutability guarantee of the Bag dst will
// eventually seal.
//
// The builder's size limit is enforced exactly as by Builder.Add: values that
// would exceed it are skipped and ErrLimit is reported, mirroring callers that
// previously ignored Add's limit error on a per-value basis. The first error
// encountered is returned; merging continues regardless.
func MergeBagsInto(dst *Builder, inputs []SourceBag) error {
	merged := mergeStableShared(inputs)
	var firstErr error
	for _, key := range merged.Keys() {
		for _, pv := range merged.Values[key] {
			if err := dst.addShared(key, pv.Value); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (m Merged) Keys() []string {
	keys := make([]string, 0, len(m.Values))
	for key := range m.Values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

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
