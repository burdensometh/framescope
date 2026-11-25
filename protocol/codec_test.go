package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestCodecRoundTripPreservesBinaryMetadata(t *testing.T) {
	var buf bytes.Buffer
	want := Frame{Version: CurrentVersion, Call: "c1", Sequence: 1, Direction: ClientToServer, Kind: FrameMessage, Payload: []byte("hello"), Metadata: []MetadataEntry{{Key: "token-bin", Value: []byte{0, 1, 2}}}}
	if err := NewEncoder(&buf).Encode(want); err != nil {
		t.Fatal(err)
	}
	got, err := NewDecoder(&buf).Decode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Metadata[0].Value, want.Metadata[0].Value) || !bytes.Equal(got.Payload, want.Payload) {
		t.Fatalf("round trip mismatch: %#v", got)
	}
}

func TestDecoderRejectsTruncatedFrame(t *testing.T) {
	data := []byte{0, 0, 0, 10, '{'}
	_, err := NewDecoder(bytes.NewReader(data)).Decode()
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want unexpected EOF, got %v", err)
	}
}

func TestFrameValidation(t *testing.T) {
	tests := []Frame{
		{Version: 9, Call: "x", Direction: ClientToServer, Kind: FrameOpen},
		{Version: 2, Call: "", Direction: ClientToServer, Kind: FrameOpen},
		{Version: 2, Call: "x", Direction: ClientToServer, Kind: FrameMessage},
		{Version: 2, Call: "x", Direction: ClientToServer, Kind: FrameFinal},
	}
	for i, frame := range tests {
		if err := frame.Validate(); err == nil {
			t.Fatalf("case %d unexpectedly valid", i)
		}
	}
}
