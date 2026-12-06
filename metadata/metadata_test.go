package metadata

import (
	"bytes"
	"testing"
)

// sameBacking reports whether a and b share the same backing array.
func sameBacking(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return &a[:1][0] == &b[:1][0]
}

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

func TestSealSharesStorageAndRemainsImmutable(t *testing.T) {
	raw := make([]byte, 4096)
	for i := range raw {
		raw[i] = byte(i%251) + 1 // avoid NUL: key is not a *-bin binary key
	}
	b := NewBuilder(8192)
	if err := b.Add("shared-key", raw); err != nil {
		t.Fatal(err)
	}
	before := b.Snapshot()
	builderStorage := b.values["shared-key"][0].Bytes
	bag := b.Seal()

	got, ok := bag.First("shared-key")
	if !ok || !bytes.Equal(got.Bytes, raw) {
		t.Fatal("sealed bag lost the value")
	}
	// Seal must not copy payload bytes: the sealed bag's internal storage is
	// one stable backing array shared with later post-seal snapshots. Accessor
	// results are clones of that array (the trust boundary), never the array
	// itself.
	internal := bag.peek("shared-key")[0].Bytes
	if !sameBacking(builderStorage, internal) {
		t.Fatal("Seal copied payload bytes instead of transferring storage")
	}
	if sameBacking(raw, internal) {
		t.Fatal("Add must still copy caller bytes at the trust boundary")
	}
	if sameBacking(internal, got.Bytes) {
		t.Fatal("accessor must return a clone, not internal storage")
	}
	// A pre-seal snapshot is independent storage.
	pre, _ := before.First("shared-key")
	if sameBacking(pre.Bytes, internal) {
		t.Fatal("pre-seal snapshot must be isolated from the sealed bag")
	}
	// Late writes are rejected and cannot disturb the sealed view.
	if err := b.Add("shared-key", []byte("intruder")); err != ErrSealed {
		t.Fatalf("want ErrSealed, got %v", err)
	}
	if err := b.Set("shared-key", []byte("intruder")); err != ErrSealed {
		t.Fatalf("want ErrSealed from Set, got %v", err)
	}
	got2, _ := bag.First("shared-key")
	if !bytes.Equal(got2.Bytes, raw) {
		t.Fatal("sealed bag was mutated after Seal")
	}
	// Snapshot after Seal shares the frozen bag rather than re-copying.
	post := b.Snapshot()
	if !bag.Equal(post) {
		t.Fatal("post-seal snapshot differs from sealed bag")
	}
	pv := post.peek("shared-key")[0].Bytes
	if !sameBacking(pv, internal) {
		t.Fatal("post-seal snapshot should share sealed storage")
	}
	if post.Len() != bag.Len() {
		t.Fatal("post-seal snapshot length differs")
	}
	// Repeated Seal is idempotent and returns the same bag.
	if !b.Seal().Equal(bag) {
		t.Fatal("repeated Seal returned a different bag")
	}
}

func TestSnapshotIsolatedFromLaterWrites(t *testing.T) {
	b := NewBuilder(4096)
	_ = b.Add("k", []byte("v1"))
	snap := b.Snapshot()
	if err := b.Add("k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	values := snap.Get("k")
	if len(values) != 1 || string(values[0].Bytes) != "v1" {
		t.Fatalf("snapshot leaked later write: %#v", values)
	}
}

func TestExportedReadsCannotMutateBag(t *testing.T) {
	b := NewBuilder(4096)
	_ = b.Add("k", []byte("orig"))
	_ = b.Add("k-bin", []byte{0, 1, 2, 0})
	bag := b.Seal()

	vals := bag.Get("k")
	vals[0].Bytes[0] = 'Z'
	first, _ := bag.First("k")
	if string(first.Bytes) != "orig" {
		t.Fatalf("Get result mutated internal state: %q", first.Bytes)
	}

	entries := bag.Entries()
	for i := range entries {
		entries[i].Value[0] = 0x7e
	}
	again, _ := bag.First("k")
	if string(again.Bytes) != "orig" {
		t.Fatalf("Entries result mutated internal state: %q", again.Bytes)
	}
	bin, _ := bag.First("k-bin")
	if !bin.Binary || !bytes.Equal(bin.Bytes, []byte{0, 1, 2, 0}) {
		t.Fatalf("binary fidelity lost: %#v", bin)
	}
}

func TestPolicyApplySharesAndPreservesBinary(t *testing.T) {
	in := NewBuilder(4096)
	_ = in.Add("baggage-bin", []byte{'a', 0, 'b'})
	_ = in.Add("traceparent", []byte("old"))
	local := NewBuilder(4096)
	_ = local.Add("traceparent", []byte("new"))
	inBag, localBag := in.Seal(), local.Seal()

	got := DefaultProxyPolicy().Apply(inBag, localBag)

	bin, ok := got.First("baggage-bin")
	if !ok || !bin.Binary || !bytes.Equal(bin.Bytes, []byte{'a', 0, 'b'}) {
		t.Fatalf("binary value not forwarded faithfully: %#v ok=%v", bin, ok)
	}
	srcInternal := inBag.peek("baggage-bin")[0].Bytes
	gotInternal := got.peek("baggage-bin")[0].Bytes
	if !sameBacking(srcInternal, gotInternal) {
		t.Fatal("Append path should share immutable payload bytes")
	}
	tp, _ := got.First("traceparent")
	if string(tp.Bytes) != "new" {
		t.Fatalf("Replace chose wrong value: %q", tp.Bytes)
	}
}

func TestMergeBagsIntoStableOrderAndLimit(t *testing.T) {
	makeBag := func(value string) Bag {
		b := NewBuilder(1024)
		_ = b.Add("result", []byte(value))
		return b.Seal()
	}
	inputs := []SourceBag{
		{Source: "b", Bag: makeBag("2")},
		{Source: "a", Bag: makeBag("1")},
	}
	dst := NewBuilder(4096)
	if err := MergeBagsInto(dst, inputs); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	merged := dst.Seal()
	values := merged.Get("result")
	if len(values) != 2 || string(values[0].Bytes) != "1" || string(values[1].Bytes) != "2" {
		t.Fatalf("merge order changed: %#v", values)
	}
	// Payloads are shared with the source bags (compare internal storage).
	srcInternal := inputs[1].Bag.peek("result")[0].Bytes // source "a" value "1"
	mergedInternal := merged.peek("result")[0].Bytes
	if !sameBacking(srcInternal, mergedInternal) {
		t.Fatal("MergeBagsInto should share immutable payloads")
	}

	// Size limit is enforced like Add: the oversized append is rejected.
	small := NewBuilder(1)
	if err := MergeBagsInto(small, inputs); err != ErrLimit {
		t.Fatalf("want ErrLimit, got %v", err)
	}
	if small.Seal().Len() != 0 {
		t.Fatal("limit-violating values must not be retained")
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

func BenchmarkSealLarge(b *testing.B) {
	// Re-build each iteration so Seal itself is measured; with copy-free Seal
	// the payload bytes are transferred, not duplicated.
	payload := bytes.Repeat([]byte("abcdefgh"), 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		builder := NewBuilder(4 << 20)
		for j := 0; j < 200; j++ {
			_ = builder.Add("large-key", payload)
		}
		_ = builder.Seal()
	}
}

func BenchmarkPolicyApplyLarge(b *testing.B) {
	in := NewBuilder(4 << 20)
	local := NewBuilder(4 << 20)
	for i := 0; i < 100; i++ {
		_ = in.Add("baggage", bytes.Repeat([]byte{'i'}, 256))
		_ = local.Add("baggage", bytes.Repeat([]byte{'l'}, 256))
	}
	inBag, localBag := in.Seal(), local.Seal()
	policy := DefaultProxyPolicy()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = policy.Apply(inBag, localBag)
	}
}

func BenchmarkMergeBagsInto(b *testing.B) {
	inputs := make([]SourceBag, 200)
	for i := range inputs {
		builder := NewBuilder(4096)
		for j := 0; j < 10; j++ {
			_ = builder.Add("key", []byte{byte(i), byte(j)})
		}
		inputs[i] = SourceBag{Source: string(rune(1000 + i)), Bag: builder.Seal()}
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		dst := NewBuilder(1 << 20)
		_ = MergeBagsInto(dst, inputs)
		_ = dst.Seal()
	}
}
