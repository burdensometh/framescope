package protocol

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// CallID is stable for the lifetime of a logical RPC call.
type CallID string

// Attempt identifies a concrete downstream attempt of a logical call.
type Attempt uint32

// Direction records which endpoint emitted a frame.
type Direction uint8

const (
	ClientToServer Direction = iota + 1
	ServerToClient
)

func (d Direction) Valid() bool { return d == ClientToServer || d == ServerToClient }

func (d Direction) String() string {
	switch d {
	case ClientToServer:
		return "client-to-server"
	case ServerToClient:
		return "server-to-client"
	default:
		return "unknown"
	}
}

// FrameKind is semantic rather than transport-level. A transport may fragment
// the encoded representation, but must present whole Frames to FrameScope.
type FrameKind uint8

const (
	FrameOpen FrameKind = iota + 1
	FrameHeader
	FrameMessage
	FrameHalfClose
	FrameCancel
	FrameTrailer
	FrameFinal
	// FrameAck is a transport-control frame carrying a cumulative delivery
	// position. It never enters a direction's data sequence space.
	FrameAck
	// FrameResume re-binds a logical call to a replacement connection
	// generation and exchanges per-direction delivery positions.
	FrameResume
)

func (k FrameKind) String() string {
	switch k {
	case FrameOpen:
		return "open"
	case FrameHeader:
		return "header"
	case FrameMessage:
		return "message"
	case FrameHalfClose:
		return "half-close"
	case FrameCancel:
		return "cancel"
	case FrameTrailer:
		return "trailer"
	case FrameFinal:
		return "final"
	case FrameAck:
		return "ack"
	case FrameResume:
		return "resume"
	default:
		return "unknown"
	}
}

// MetadataEntry preserves binary values. Keys ending in -bin are not coerced
// to UTF-8 by the protocol layer.
type MetadataEntry struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// Frame is the stable in-process protocol representation.
type Frame struct {
	Version   uint16          `json:"version"`
	Call      CallID          `json:"call"`
	Parent    CallID          `json:"parent,omitempty"`
	Attempt   Attempt         `json:"attempt,omitempty"`
	Sequence  uint64          `json:"sequence"`
	Direction Direction       `json:"direction"`
	Kind      FrameKind       `json:"kind"`
	Metadata  []MetadataEntry `json:"metadata,omitempty"`
	Payload   []byte          `json:"payload,omitempty"`
	Status    Status          `json:"status,omitempty"`
	Deadline  int64           `json:"deadline_unix_nano,omitempty"`
}

var (
	ErrInvalidCallID  = errors.New("protocol: invalid call id")
	ErrInvalidFrame   = errors.New("protocol: invalid frame")
	ErrFrameTooLarge  = errors.New("protocol: frame too large")
	ErrUnsupportedVsn = errors.New("protocol: unsupported version")
)

const (
	CurrentVersion = 2
	MaxFrameBytes  = 4 << 20
	MaxMetadata    = 128 << 10
)

func (f Frame) Validate() error {
	if f.Version != 1 && f.Version != CurrentVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVsn, f.Version)
	}
	if strings.TrimSpace(string(f.Call)) == "" {
		return ErrInvalidCallID
	}
	if !f.Direction.Valid() {
		return fmt.Errorf("%w: direction", ErrInvalidFrame)
	}
	if f.Kind < FrameOpen || f.Kind > FrameResume {
		return fmt.Errorf("%w: kind", ErrInvalidFrame)
	}
	if f.Kind == FrameMessage && len(f.Payload) == 0 {
		return fmt.Errorf("%w: empty message", ErrInvalidFrame)
	}
	if f.Kind != FrameFinal && !f.Status.IsZero() {
		return fmt.Errorf("%w: status outside final", ErrInvalidFrame)
	}
	if f.Kind == FrameFinal && f.Status.IsZero() {
		return fmt.Errorf("%w: missing final status", ErrInvalidFrame)
	}
	if f.Deadline < 0 {
		return fmt.Errorf("%w: negative deadline", ErrInvalidFrame)
	}
	total := 0
	for _, e := range f.Metadata {
		if err := ValidateMetadataKey(e.Key); err != nil {
			return err
		}
		total += len(e.Key) + len(e.Value)
	}
	if total > MaxMetadata {
		return fmt.Errorf("%w: metadata %d", ErrFrameTooLarge, total)
	}
	return nil
}

func ValidateMetadataKey(key string) error {
	if key == "" || key != strings.ToLower(key) {
		return fmt.Errorf("%w: metadata key %q", ErrInvalidFrame, key)
	}
	for _, r := range key {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return fmt.Errorf("%w: metadata key %q", ErrInvalidFrame, key)
	}
	return nil
}

func (f Frame) DeadlineTime() (time.Time, bool) {
	if f.Deadline == 0 {
		return time.Time{}, false
	}
	return time.Unix(0, f.Deadline), true
}
