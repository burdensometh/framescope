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
