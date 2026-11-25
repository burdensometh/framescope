package metadata

import (
	"bytes"
	"testing"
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
