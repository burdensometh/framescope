package observe

import (
	"bytes"
	"testing"
	"time"

	"framescope/protocol"
)

func TestLogRejectsEventsAfterFinal(t *testing.T) {
	log := NewLog()
	if !log.Append(Event{Call: "c", Sequence: 1, Kind: KindOpen}) {
		t.Fatal("open rejected")
	}
	if !log.Append(Event{Call: "c", Sequence: 2, Kind: KindFinal, Status: protocol.OK()}) {
		t.Fatal("final rejected")
	}
	if log.Append(Event{Call: "c", Sequence: 3, Kind: KindMessage, Bytes: 2}) {
		t.Fatal("post-final message accepted")
	}
}

func TestLegacyV1RoundTripAndSnapshot(t *testing.T) {
	events := []Event{
		{Call: "root", Sequence: 1, At: time.Unix(100, 0), Kind: KindOpen},
		{Call: "root", Sequence: 2, At: time.Unix(101, 0), Kind: KindMessage, Bytes: 7},
		{Call: "root", Sequence: 3, At: time.Unix(102, 0), Kind: KindFinal, Status: protocol.OK(), Labels: map[string]string{"cause": "remote"}},
	}
	var buf bytes.Buffer
	enc := NewLegacyV1Encoder(&buf)
	for _, event := range events {
		if err := enc.Encode(event); err != nil {
			t.Fatal(err)
		}
	}
	decoded, err := DecodeLegacyV1(&buf)
	if err != nil {
		t.Fatal(err)
	}
	snap := BuildSnapshot(decoded)["root"]
	if snap.Messages != 1 || snap.MessageBytes != 7 || !snap.Final.Success() || snap.FinalCause != "remote" {
		t.Fatalf("snapshot=%#v", snap)
	}
}

func TestSnapshotExplainsQuotaAndSendVerdicts(t *testing.T) {
	events := []Event{
		{Call: "client", Sequence: 1, Kind: KindSendBlocked, QuotaLimit: 1, Outstanding: 1, Quota: 0, Reason: "quota"},
		{Call: "client", Sequence: 2, Kind: KindSendAccepted, QuotaLimit: 1, Outstanding: 1, Quota: 0},
		{Call: "client", Sequence: 3, Kind: KindSendRejected, QuotaLimit: 1, Outstanding: 1, Quota: 0, Reason: "quota"},
		{Call: "client", Sequence: 4, Kind: KindQuotaReleased, QuotaLimit: 1, Outstanding: 0, Quota: 1},
		{Call: "client", Sequence: 5, Kind: KindFinal, Status: protocol.ErrorStatus(protocol.CodeCanceled, "stop"), Labels: map[string]string{"cause": "local-cancel", "reason": "call-final"}},
	}
	snap := BuildSnapshot(events)["client"]
	if snap.SendBlocked != 1 || snap.SendAccepted != 1 || snap.SendRejected != 1 || snap.QuotaReleased != 1 {
		t.Fatalf("counters=%#v", snap)
	}
	if snap.SendQuotaLimit != 1 || snap.Outstanding != 0 || snap.QuotaAvailable != 1 {
		t.Fatalf("quota view=%#v", snap)
	}
	if snap.LastSend != KindQuotaReleased {
		t.Fatalf("last send=%v", snap.LastSend)
	}
	if snap.Final.Success() || snap.Final.Code != protocol.CodeCanceled || snap.Final.Message != "stop" {
		t.Fatalf("final=%#v", snap.Final)
	}
	if snap.FinalCause != "local-cancel" {
		t.Fatalf("cause=%q", snap.FinalCause)
	}
}

func TestSendQuotaFieldsRoundTripV2(t *testing.T) {
	events := []Event{
		{Call: "c", Sequence: 1, Kind: KindSendBlocked, QuotaLimit: 2, Outstanding: 2, Quota: 0, Reason: "quota"},
	}
	var buf bytes.Buffer
	if err := EncodeV2(&buf, events); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeV2(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 1 || decoded[0].QuotaLimit != 2 || decoded[0].Outstanding != 2 || decoded[0].Quota != 0 || decoded[0].Reason != "quota" {
		t.Fatalf("decoded=%#v", decoded)
	}
}
