package protocol

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Encoder writes length-prefixed JSON frames. The framing is intentionally
// simple: transport reliability belongs outside FrameScope.
type Encoder struct{ w io.Writer }

func NewEncoder(w io.Writer) *Encoder { return &Encoder{w: w} }

func (e *Encoder) Encode(frame Frame) error {
	if frame.Version == 0 {
		frame.Version = CurrentVersion
	}
	if err := frame.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(frame)
	if err != nil {
		return fmt.Errorf("protocol: marshal: %w", err)
	}
	if len(payload) > MaxFrameBytes {
		return fmt.Errorf("%w: %d", ErrFrameTooLarge, len(payload))
	}
	var head [4]byte
	binary.BigEndian.PutUint32(head[:], uint32(len(payload)))
	if err := writeFull(e.w, head[:]); err != nil {
		return err
	}
	return writeFull(e.w, payload)
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

type Decoder struct {
	r      *bufio.Reader
	maxLen int
}

func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{r: bufio.NewReader(r), maxLen: MaxFrameBytes}
}

func (d *Decoder) Decode() (Frame, error) {
	var head [4]byte
	if _, err := io.ReadFull(d.r, head[:]); err != nil {
		return Frame{}, err
	}
	n := int(binary.BigEndian.Uint32(head[:]))
	if n <= 0 || n > d.maxLen {
		return Frame{}, fmt.Errorf("%w: %d", ErrFrameTooLarge, n)
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(d.r, payload); err != nil {
		return Frame{}, err
	}
	var frame Frame
	if err := json.Unmarshal(payload, &frame); err != nil {
		return Frame{}, fmt.Errorf("protocol: decode: %w", err)
	}
	if err := frame.Validate(); err != nil {
		return Frame{}, err
	}
	return frame, nil
}

// DecodeAll is useful for loopback tests and event replay.
func DecodeAll(r io.Reader) ([]Frame, error) {
	d := NewDecoder(r)
	var out []Frame
	for {
		f, err := d.Decode()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
}
