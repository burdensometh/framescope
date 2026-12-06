package observe

import (
	"bytes"
	"os"
	"reflect"
	"testing"

	"framescope/completion"
	"framescope/metadata"
	"framescope/protocol"
)

func TestFinalEventMatchesWinningFinalAndBranch(t *testing.T) {
	receipt := protocol.NewCauseReceipt("root", protocol.CauseLocalCancel, "user canceled")
	final := completion.Final{
		Status:  protocol.ErrorStatus(protocol.CodeCanceled, "user canceled"),
		Trailer: metadata.Empty(),
		Cause:   completion.CauseLocalCancel,
		Receipt: receipt,
	}
	event := FinalEvent("child", "root", final, KindFinal)
	if event.Cause != final.Receipt.ID || event.Root != protocol.CauseLocalCancel {
		t.Fatalf("event=%#v", event)
	}
	if event.Labels["cause"] != "local-cancel" {
		t.Fatalf("labels=%#v", event.Labels)
	}
	// Mutating the event labels must not leak into the final status details.
	if len(final.Status.Details) != 0 {
		t.Fatalf("final details mutated: %#v", final.Status.Details)
	}
	snap := BuildSnapshot([]Event{{Call: "child", Sequence: 1, Kind: KindFinal, Status: event.Status, Cause: event.Cause, Root: event.Root, Labels: event.Labels}})["child"]
	if snap.CauseID != receipt.ID || snap.RootCause != protocol.CauseLocalCancel || snap.FinalCause != "local-cancel" {
		t.Fatalf("snapshot=%#v", snap)
	}
}

func TestLegacyV1SampleRoundTripsUnchanged(t *testing.T) {
	raw, err := os.ReadFile("../testdata/v1-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	events, err := DecodeLegacyV1(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	enc := NewLegacyV1Encoder(&buf)
	for _, event := range events {
		if err := enc.Encode(event); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(buf.Bytes(), raw) {
		t.Fatalf("v1 sample changed:\n got %s\nwant %s", buf.Bytes(), raw)
	}
}
