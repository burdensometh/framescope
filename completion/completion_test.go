package completion

import (
	"sync"
	"testing"
	"time"

	"framescope/metadata"
	"framescope/protocol"
)

func TestArbiterFirstFactWins(t *testing.T) {
	a := NewArbiter()
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan bool, 2)
	commit := func(status protocol.Status, cause Cause) {
		defer wg.Done()
		<-start
		_, won, err := a.TryCommit(status, metadata.Empty(), cause, time.Unix(0, 0))
		if err != nil {
			t.Error(err)
		}
		results <- won
	}
	wg.Add(2)
	go commit(protocol.OK(), CauseRemote)
	go commit(protocol.ErrorStatus(protocol.CodeCanceled, "cancel"), CauseLocalCancel)
	close(start)
	wg.Wait()
	close(results)
	winners := 0
	for won := range results {
		if won {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("winners=%d", winners)
	}
}

func TestAggregatePreservesPartialSuccess(t *testing.T) {
	branches := []BranchFinal{
		{Branch: "a", Final: Final{Status: protocol.OK(), Trailer: metadata.Empty()}},
		{Branch: "b", Final: Final{Status: protocol.ErrorStatus(protocol.CodeUnavailable, "down"), Trailer: metadata.Empty()}},
	}
	got := Aggregate(branches)
	if got.Status.Code != protocol.CodePartial || got.Status.Details["b"] == "" {
		t.Fatalf("aggregate=%#v", got)
	}
}

func TestAggregateSharesTrailerPayloadsInStableOrder(t *testing.T) {
	bag := func(value string) metadata.Bag {
		b := metadata.NewBuilder(1024)
		_ = b.Add("result-bin", []byte(value))
		return b.Seal()
	}
	branches := []BranchFinal{
		{Branch: "b", Final: Final{Status: protocol.OK(), Trailer: bag("22")}},
		{Branch: "a", Final: Final{Status: protocol.OK(), Trailer: bag("11")}},
	}
	got := Aggregate(branches)
	values := got.Trailer.Get("result-bin")
	if len(values) != 2 || string(values[0].Bytes) != "11" || string(values[1].Bytes) != "22" {
		t.Fatalf("trailer merge order changed: %#v", values)
	}
	for _, v := range values {
		if !v.Binary {
			t.Fatal("binary flag lost during aggregation")
		}
	}
	if !values[0].Binary || got.Trailer.Size() == 0 {
		t.Fatal("aggregated trailer lost size accounting")
	}
}

func TestArbiterSharesImmutableTrailer(t *testing.T) {
	b := metadata.NewBuilder(1024)
	_ = b.Add("trace", []byte("frozen"))
	trailer := b.Seal()

	a := NewArbiter()
	final, won, err := a.TryCommit(protocol.OK(), trailer, CauseRemote, time.Unix(0, 1))
	if err != nil || !won {
		t.Fatalf("commit failed: won=%v err=%v", won, err)
	}
	snapshot, ok := a.Snapshot()
	if !ok {
		t.Fatal("snapshot missing after commit")
	}
	// All committed views expose the same immutable contents.
	if !final.Trailer.Equal(trailer) || !snapshot.Trailer.Equal(trailer) {
		t.Fatal("committed trailer differs from the committed bag")
	}
	// Mutating a value returned by the legacy API cannot reach stored state.
	exposed := snapshot.Trailer.Get("trace")
	exposed[0].Bytes[0] = 'X'
	again, _ := a.Snapshot()
	if v, _ := again.Trailer.First("trace"); string(v.Bytes) != "frozen" {
		t.Fatalf("trailer internal state mutated through returned slice: %q", v.Bytes)
	}
}
