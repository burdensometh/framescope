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

func TestArbiterKeepsWinningReceiptOnly(t *testing.T) {
	a := NewArbiter()
	local := protocol.NewCauseReceipt("c", protocol.CauseLocalCancel, "user canceled")
	_, won, err := a.TryCommitReceipt(protocol.ErrorStatus(protocol.CodeCanceled, "user canceled"), metadata.Empty(), CauseLocalCancel, local, time.Unix(0, 0))
	if err != nil || !won {
		t.Fatalf("first commit won=%v err=%v", won, err)
	}
	deadline := protocol.NewCauseReceipt("c", protocol.CauseDeadline, "late")
	if _, won, err := a.TryCommitReceipt(protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "late"), metadata.Empty(), CauseDeadline, deadline, time.Unix(0, 1)); err != nil || won {
		t.Fatalf("second commit won=%v err=%v", won, err)
	}
	final := a.Wait()
	if final.Receipt.ID != local.ID || final.CauseID() != local.ID {
		t.Fatalf("winning receipt replaced: %#v", final.Receipt)
	}
}

func TestAggregateCarriesRepresentativeCause(t *testing.T) {
	receipt := protocol.NewCauseReceipt("b", protocol.CauseDeadline, "timed out")
	branches := []BranchFinal{
		{Branch: "a", Final: Final{Status: protocol.OK(), Trailer: metadata.Empty()}},
		{Branch: "b", Final: Final{Status: protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "timed out"), Trailer: metadata.Empty(), Cause: CauseDeadline, Receipt: receipt}},
	}
	got := Aggregate(branches)
	if got.Receipt.ID != receipt.ID || got.Cause != CauseDeadline {
		t.Fatalf("aggregate lost cause: %#v", got)
	}
}
