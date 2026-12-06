package observe

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"framescope/protocol"
)

type legacyV1 struct {
	Call   string            `json:"call"`
	Parent string            `json:"parent,omitempty"`
	Seq    uint64            `json:"seq"`
	UnixMS int64             `json:"unix_ms"`
	Type   string            `json:"type"`
	Code   string            `json:"code,omitempty"`
	Text   string            `json:"text,omitempty"`
	Tags   map[string]string `json:"tags,omitempty"`
	Bytes  int               `json:"bytes,omitempty"`
	// Cause is omitted when empty, so recordings that predate it (including
	// testdata/v1-events.jsonl) round-trip byte-for-byte.
	Cause string `json:"cause,omitempty"`
	Root  string `json:"root,omitempty"`
}

type LegacyV1Encoder struct{ w io.Writer }

func NewLegacyV1Encoder(w io.Writer) *LegacyV1Encoder { return &LegacyV1Encoder{w: w} }

func (e *LegacyV1Encoder) Encode(event Event) error {
	record := legacyV1{
		Call: string(event.Call), Parent: string(event.Parent), Seq: event.Sequence,
		UnixMS: event.At.UnixMilli(), Type: string(event.Kind), Text: event.Status.Message,
		Tags: event.Labels, Bytes: event.Bytes, Cause: string(event.Cause),
	}
	if event.Root.Valid() {
		record.Root = event.Root.String()
	}
	if !event.Status.IsZero() {
		record.Code = event.Status.Code.String()
	}
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	_, err = e.w.Write(payload)
	return err
}

func DecodeLegacyV1(r io.Reader) ([]Event, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var out []Event
	line := 0
	for scanner.Scan() {
		line++
		var record legacyV1
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, fmt.Errorf("observe: v1 line %d: %w", line, err)
		}
		event := Event{
			Version: 1, Call: protocol.CallID(record.Call), Parent: protocol.CallID(record.Parent),
			Sequence: record.Seq, At: time.UnixMilli(record.UnixMS), Kind: Kind(record.Type),
			Labels: record.Tags, Bytes: record.Bytes, Cause: protocol.CauseID(record.Cause),
		}
		_ = event.Root.UnmarshalText([]byte(record.Root))
		if record.Code != "" {
			event.Status = protocol.Status{Code: parseCode(record.Code), Message: record.Text}
		}
		out = append(out, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func parseCode(text string) protocol.Code {
	for _, code := range []protocol.Code{protocol.CodeOK, protocol.CodeCanceled, protocol.CodeDeadlineExceeded, protocol.CodeInvalidArgument, protocol.CodeUnavailable, protocol.CodeInternal, protocol.CodePartial} {
		if code.String() == text {
			return code
		}
	}
	return protocol.CodeInternal
}

func EncodeV2(w io.Writer, events []Event) error {
	enc := json.NewEncoder(w)
	for _, event := range events {
		event.Version = 2
		if err := enc.Encode(event); err != nil {
			return err
		}
	}
	return nil
}

func DecodeV2(r io.Reader) ([]Event, error) {
	dec := json.NewDecoder(r)
	var out []Event
	for {
		var event Event
		if err := dec.Decode(&event); err != nil {
			if err == io.EOF {
				return out, nil
			}
			return nil, err
		}
		out = append(out, event)
	}
}
