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

func TestAggregateRecordsTrailerFailureAttribution(t *testing.T) {
	failedTrailer := metadata.NewBuilder(1024)
	_ = failedTrailer.Add("retry", []byte("later"))
	okTrailer := metadata.NewBuilder(1024)
	_ = okTrailer.Add("retry", []byte("now"))
	got := Aggregate([]BranchFinal{
		{Branch: "a", Final: Final{Status: protocol.OK(), Trailer: okTrailer.Seal()}},
		{Branch: "b", Final: Final{Status: protocol.ErrorStatus(protocol.CodeUnavailable, "down"), Trailer: failedTrailer.Seal()}},
	})
	failed := 0
	for _, audit := range got.TrailerSources {
		if audit.Failed {
			failed++
			if audit.Source != "b" || audit.Status.Code != protocol.CodeUnavailable {
				t.Fatalf("audit=%#v", audit)
			}
		}
	}
	if failed != 1 || len(got.TrailerSources) != 2 {
		t.Fatalf("attribution=%#v", got.TrailerSources)
	}
	// The merged bag still carries both values, matching legacy all-values behavior.
	if values := got.Trailer.Get("retry"); len(values) != 2 {
		t.Fatalf("trailer values=%d, want 2", len(values))
	}
}
