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
func MergeStable(inputs []SourceBag) Merged {
	copyInputs := append([]SourceBag(nil), inputs...)
	sort.SliceStable(copyInputs, func(i, j int) bool { return copyInputs[i].Source < copyInputs[j].Source })
	out := Merged{Values: make(map[string][]ProvenanceValue)}
	for _, input := range copyInputs {
		for _, key := range input.Bag.Keys() {
			for _, value := range input.Bag.Get(key) {
				out.Values[key] = append(out.Values[key], ProvenanceValue{Source: input.Source, Value: value})
			}
		}
	}
	return out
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
