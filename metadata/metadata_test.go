package metadata

import (
	"bytes"
	"fmt"
	"testing"

	"framescope/protocol"
)

func TestBuilderSealCopiesAndRejectsLateMutation(t *testing.T) {
	raw := []byte("one")
	b := NewBuilder(1024)
	if err := b.Add("x-key", raw); err != nil {
		t.Fatal(err)
	}
	bag := b.Seal()
	raw[0] = 'X'
	value, _ := bag.First("X-Key")
	if string(value.Bytes) != "one" {
		t.Fatalf("bag aliases caller: %q", value.Bytes)
	}
	if err := b.Add("late", []byte("value")); err != ErrSealed {
		t.Fatalf("want sealed, got %v", err)
	}
}

func TestPolicyDoesNotForwardAuthorization(t *testing.T) {
	in := NewBuilder(1024)
	_ = in.Add("authorization", []byte("secret"))
	_ = in.Add("traceparent", []byte("old"))
	local := NewBuilder(1024)
	_ = local.Add("traceparent", []byte("new"))
	got := DefaultProxyPolicy().Apply(in.Seal(), local.Seal())
	if _, ok := got.First("authorization"); ok {
		t.Fatal("authorization crossed proxy hop")
	}
	value, _ := got.First("traceparent")
	if string(value.Bytes) != "new" {
		t.Fatalf("traceparent=%q", value.Bytes)
	}
}

func TestMergeStableIndependentOfCompletionOrder(t *testing.T) {
	makeBag := func(value string) Bag {
		b := NewBuilder(1024)
		_ = b.Add("result", []byte(value))
		return b.Seal()
	}
	a := MergeStable([]SourceBag{{Source: "b", Bag: makeBag("2")}, {Source: "a", Bag: makeBag("1")}})
	b := MergeStable([]SourceBag{{Source: "a", Bag: makeBag("1")}, {Source: "b", Bag: makeBag("2")}})
	if !a.Equal(b) {
		t.Fatalf("merge depends on order: %#v %#v", a, b)
	}
	if !bytes.Equal(a.Values["result"][0].Value.Bytes, []byte("1")) {
		t.Fatal("sources not sorted")
	}
}

func BenchmarkMergeStable(b *testing.B) {
	inputs := make([]SourceBag, 200)
	for i := range inputs {
		builder := NewBuilder(4096)
		for j := 0; j < 10; j++ {
			_ = builder.Add("key", []byte{byte(i), byte(j)})
		}
		inputs[i] = SourceBag{Source: string(rune(1000 + i)), Bag: builder.Seal()}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = MergeStable(inputs)
	}
}

func mustBag(t *testing.T, entries ...protocol.MetadataEntry) Bag {
	t.Helper()
	bag, err := FromEntries(entries)
	if err != nil {
		t.Fatalf("FromEntries: %v", err)
	}
	return bag
}

func TestMergeSourcesOrdersByTrustThenName(t *testing.T) {
	bags := map[string]Bag{
		"zeta":  mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("z")}),
		"alpha": mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("a")}),
		"beta":  mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("b")}),
	}
	inputs := []MergeSource{
		{Source: "zeta", Bag: bags["zeta"], Status: protocol.OK()},
		{Source: "alpha", Bag: bags["alpha"], Status: protocol.OK()},
		{Source: "beta", Bag: bags["beta"], Status: protocol.OK()},
	}
	policy := MergePolicy{Preferred: []string{"zeta", "beta"}}
	got := MergeSources(inputs, policy)
	order := []string{}
	for _, pv := range got.Values["k"] {
		order = append(order, pv.Source)
	}
	want := []string{"zeta", "beta", "alpha"}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
	// alpha is unlisted and therefore untrusted; preferred sources are trusted.
	for _, pv := range got.Values["k"] {
		if want := pv.Source != "alpha"; pv.Trusted != want {
			t.Fatalf("trust for %s = %v", pv.Source, pv.Trusted)
		}
	}
	// Reordering inputs must not change observable order or audit trail.
	shuffled := []MergeSource{inputs[2], inputs[0], inputs[1]}
	other := MergeSources(shuffled, policy)
	if fmt.Sprint(other.Values["k"]) != fmt.Sprint(got.Values["k"]) {
		t.Fatal("order depends on input order")
	}
	if fmt.Sprint(other.Sources) != fmt.Sprint(got.Sources) {
		t.Fatalf("audit depends on input order: %#v vs %#v", got.Sources, other.Sources)
	}
}

func TestMergeSourcesPreservesBinaryWithoutTranscoding(t *testing.T) {
	raw := []byte{0x00, 0xff, 0x80, 'b', 'i', 'n'}
	inputs := []MergeSource{
		{Source: "a", Bag: mustBag(t, protocol.MetadataEntry{Key: "trace-bin", Value: raw}), Status: protocol.OK()},
	}
	merged := MergeSources(inputs, MergePolicy{})
	pv := merged.Values["trace-bin"][0]
	if !pv.Value.Binary {
		t.Fatal("binary flag lost")
	}
	if !bytes.Equal(pv.Value.Bytes, raw) {
		t.Fatalf("binary bytes changed: %v", pv.Value.Bytes)
	}
	value, ok, err := merged.Select("trace-bin", SelectionPolicy{})
	if err != nil || !ok {
		t.Fatalf("select: ok=%v err=%v", ok, err)
	}
	if !value.Binary || !bytes.Equal(value.Bytes, raw) {
		t.Fatalf("select transcoded binary: %+v", value)
	}
	bag, err := merged.Resolve(SelectionPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := bag.First("trace-bin")
	if !got.Binary || !bytes.Equal(got.Bytes, raw) {
		t.Fatalf("resolve transcoded binary: %+v", got)
	}
}

func TestMergeSourcesFailedSourcesRemainAuditable(t *testing.T) {
	inputs := []MergeSource{
		{Source: "a", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("a")}), Status: protocol.OK()},
		{Source: "b", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("b")}), Status: protocol.ErrorStatus(protocol.CodeUnavailable, "offline")},
		{Source: "c", Bag: Empty(), Status: protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "late")},
	}
	merged := MergeSources(inputs, MergePolicy{})
	// Failed values stay in provenance for audit.
	if len(merged.Values["k"]) != 2 {
		t.Fatalf("failed value dropped: %#v", merged.Values["k"])
	}
	if pv := merged.Values["k"][1]; pv.Source != "b" || !pv.Failed {
		t.Fatalf("failure not attributed: %#v", pv)
	}
	// Every input is audited, including the one with no values.
	if len(merged.Sources) != 3 {
		t.Fatalf("audit len=%d", len(merged.Sources))
	}
	failed := merged.FailedSources()
	if len(failed) != 2 || failed[0].Source != "b" || failed[1].Source != "c" {
		t.Fatalf("failed sources=%#v", failed)
	}
	if failed[1].Values != 0 || failed[1].Status.Message != "late" {
		t.Fatalf("empty source audit=%#v", failed[1])
	}
	// A failed source never wins while a successful source supplied the key.
	value, ok, err := merged.Select("k", SelectionPolicy{})
	if err != nil || !ok || string(value.Bytes) != "a" {
		t.Fatalf("select=%q ok=%v err=%v", value.Bytes, ok, err)
	}
}

func TestSelectAllowFailedWhenNoSuccess(t *testing.T) {
	inputs := []MergeSource{
		{Source: "b", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("b")}), Status: protocol.ErrorStatus(protocol.CodeUnavailable, "down")},
	}
	merged := MergeSources(inputs, MergePolicy{})
	if _, ok, err := merged.Select("k", SelectionPolicy{}); ok || err != nil {
		t.Fatalf("failed value selected without opt-in: ok=%v err=%v", ok, err)
	}
	value, ok, err := merged.Select("k", SelectionPolicy{AllowFailed: true})
	if err != nil || !ok || string(value.Bytes) != "b" {
		t.Fatalf("allow failed: %q ok=%v err=%v", value.Bytes, ok, err)
	}
}

func TestSelectConflictPolicies(t *testing.T) {
	inputs := []MergeSource{
		{Source: "a", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("a")}), Status: protocol.OK()},
		{Source: "b", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("b")}), Status: protocol.OK()},
	}
	merged := MergeSources(inputs, MergePolicy{})
	first, _, _ := merged.Select("k", SelectionPolicy{Conflict: FirstWins})
	last, _, _ := merged.Select("k", SelectionPolicy{Conflict: LastWins})
	if string(first.Bytes) != "a" || string(last.Bytes) != "b" {
		t.Fatalf("first=%q last=%q", first.Bytes, last.Bytes)
	}
	if _, _, err := merged.Select("k", SelectionPolicy{Conflict: RejectConflict}); err != ErrConflict {
		t.Fatalf("want ErrConflict, got %v", err)
	}
	bag, err := merged.Resolve(SelectionPolicy{Conflict: RejectConflict})
	if err != ErrConflict || len(bag.Keys()) != 0 {
		t.Fatalf("resolve conflict: bag=%v err=%v", bag.Keys(), err)
	}
}

func TestSelectNonConflictingAgreement(t *testing.T) {
	inputs := []MergeSource{
		{Source: "a", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("same")}), Status: protocol.OK()},
		{Source: "b", Bag: mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("same")}), Status: protocol.OK()},
	}
	merged := MergeSources(inputs, MergePolicy{})
	if _, _, err := merged.Select("k", SelectionPolicy{Conflict: RejectConflict}); err != nil {
		t.Fatalf("agreeing values rejected: %v", err)
	}
}

func TestMergeStableLegacyCompatibility(t *testing.T) {
	bagA := mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("1")})
	bagB := mustBag(t, protocol.MetadataEntry{Key: "k", Value: []byte("2")})
	legacy := MergeStable([]SourceBag{{Source: "b", Bag: bagB}, {Source: "a", Bag: bagA}})
	// Legacy ordering and Equal semantics are unchanged.
	if !bytes.Equal(legacy.Values["k"][0].Value.Bytes, []byte("1")) {
		t.Fatal("legacy order changed")
	}
	// Every legacy source is treated as successful and trusted.
	for _, pv := range legacy.Values["k"] {
		if pv.Failed || !pv.Trusted {
			t.Fatalf("legacy provenance altered: %#v", pv)
		}
	}
	for _, audit := range legacy.Sources {
		if audit.Failed || audit.Status.Code != protocol.CodeOK {
			t.Fatalf("legacy audit=%#v", audit)
		}
	}
	// Legacy and policy-aware merges of the same inputs compare equal.
	aware := MergeWithPolicy([]SourceBag{{Source: "b", Bag: bagB}, {Source: "a", Bag: bagA}}, MergePolicy{})
	if !legacy.Equal(aware) {
		t.Fatalf("legacy Equal mismatch: %#v %#v", legacy, aware)
	}
}
