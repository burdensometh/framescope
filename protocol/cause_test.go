package protocol

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestCauseReceiptAtHopPreservesRootAndBound(t *testing.T) {
	origin := NewCauseReceipt("root", CauseLocalCancel, strings.Repeat("d", MaxCauseDetail+64))
	if err := origin.Validate(); err != nil {
		t.Fatalf("bounding produced invalid receipt: %v", err)
	}
	hop := origin.AtHop("descendant", CauseParentCancel, "ancestor canceled")
	if hop.ID != origin.ID || hop.Root != CauseLocalCancel || hop.Origin != "root" {
		t.Fatalf("hop lost chain identity: %#v", hop)
	}
	if hop.Direct != CauseParentCancel || hop.Hop != "descendant" {
		t.Fatalf("hop did not record local reason: %#v", hop)
	}
}

func TestCausePropagationSizeIndependentOfDepth(t *testing.T) {
	receipt := NewCauseReceipt("root", CauseDeadline, "deadline exceeded")
	for i := 0; i < 1000; i++ {
		receipt = receipt.AtHop(CallID("h"+strings.Repeat("x", 8)), CauseParentCancel, "ancestor canceled")
	}
	encoded, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > 512 {
		t.Fatalf("receipt grew with ancestry depth: %d bytes", len(encoded))
	}
	if receipt.ID == "" || receipt.Root != CauseDeadline {
		t.Fatalf("root cause lost: %#v", receipt)
	}
}

func TestCauseReceiptCarriesNoMetadataSlot(t *testing.T) {
	encoded, err := json.Marshal(NewCauseReceipt("root", CauseLocalCancel, "stop"))
	if err != nil {
		t.Fatal(err)
	}
	lower := strings.ToLower(string(encoded))
	for _, forbidden := range []string{"authorization", "traceparent", "baggage", "metadata"} {
		if strings.Contains(lower, forbidden) {
			t.Fatalf("receipt encoding mentions %q", forbidden)
		}
	}
}

func TestCauseFrameRoundTripAndRejectsCauseOnMessage(t *testing.T) {
	receipt := NewCauseReceipt("upstream", CauseLocalCancel, "user canceled")
	var buf bytes.Buffer
	frame := Frame{Version: CurrentVersion, Call: "c1", Sequence: 1, Direction: ClientToServer, Kind: FrameCancel, Cause: &receipt}
	if err := NewEncoder(&buf).Encode(frame); err != nil {
		t.Fatal(err)
	}
	got, err := NewDecoder(&buf).Decode()
	if err != nil {
		t.Fatal(err)
	}
	if got.Cause == nil || got.Cause.ID != receipt.ID || got.Cause.Root != CauseLocalCancel {
		t.Fatalf("receipt lost over codec: %#v", got.Cause)
	}
	bad := Frame{Version: CurrentVersion, Call: "c1", Sequence: 2, Direction: ClientToServer, Kind: FrameMessage, Payload: []byte("x"), Cause: &receipt}
	if err := bad.Validate(); err == nil {
		t.Fatal("message frame accepted cause")
	}
}

func TestCauseErrorSurvivesContext(t *testing.T) {
	receipt := NewCauseReceipt("root", CauseParentCancel, "ancestor canceled")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(NewCauseError(receipt))
	got, ok := CauseReceiptFromContext(ctx)
	if !ok || got.ID != receipt.ID || got.Root != receipt.Root {
		t.Fatalf("context lost receipt: %#v ok=%v", got, ok)
	}
	var causeErr *CauseError
	if !errors.As(context.Cause(ctx), &causeErr) {
		t.Fatal("context cause is not CauseError")
	}
}
