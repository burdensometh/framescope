package protocol

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

var (
	ErrInvalidCauseID     = errors.New("protocol: invalid cause id")
	ErrInvalidCause       = errors.New("protocol: invalid cause receipt")
	ErrCauseDetailTooLong = errors.New("protocol: cause detail too long")
)

// CauseKind names the direct reason a hop committed its final status.
type CauseKind uint8

const (
	CauseRemote CauseKind = iota + 1
	CauseLocalCancel
	CauseParentCancel
	CauseDeadline
	CauseTransport
)

// Cause is kept as an alias because completion historically exposed the
// enumeration under this shorter name.
type Cause = CauseKind

func (c CauseKind) Valid() bool { return c >= CauseRemote && c <= CauseTransport }

func (c CauseKind) String() string {
	switch c {
	case CauseRemote:
		return "remote"
	case CauseLocalCancel:
		return "local-cancel"
	case CauseParentCancel:
		return "parent-cancel"
	case CauseDeadline:
		return "deadline"
	case CauseTransport:
		return "transport"
	default:
		return "unknown"
	}
}

func (c CauseKind) MarshalText() ([]byte, error) {
	if !c.Valid() {
		return []byte("unknown"), nil
	}
	return []byte(c.String()), nil
}

func (c *CauseKind) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "remote":
		*c = CauseRemote
	case "local-cancel":
		*c = CauseLocalCancel
	case "parent-cancel":
		*c = CauseParentCancel
	case "deadline":
		*c = CauseDeadline
	case "transport":
		*c = CauseTransport
	case "", "unknown":
		*c = 0
	default:
		return fmt.Errorf("%w: %q", ErrInvalidCause, text)
	}
	return nil
}

// CauseID is stable for one cancellation causal chain. Every descendant that
// is canceled because of the same originating event carries the same CauseID.
type CauseID string

// MaxCauseDetail bounds the free-form part of a receipt. Receipts always carry
// the immediate cause and the origin cause; they never accumulate one detail
// per ancestor, so a chain of any depth stays this large.
const MaxCauseDetail = 256

var causeSequence atomic.Uint64

// NewCauseID creates a process-local identifier. The sequence, not wall-clock
// time, makes IDs unique and comparable without making receipts depend on
// clock state.
func NewCauseID(origin CallID, kind CauseKind) CauseID {
	seq := causeSequence.Add(1)
	name := strings.TrimSpace(string(origin))
	if name == "" {
		name = "anonymous"
	}
	if len(name) > 64 {
		name = name[:64]
	}
	if !kind.Valid() {
		kind = 0
	}
	return CauseID(fmt.Sprintf("cause:%s:%s:%d", name, kind.String(), seq))
}

// BoundCauseDetail truncates detail to the protocol-wide limit. Callers should
// use it whenever a user or peer supplied string enters a receipt.
func BoundCauseDetail(detail string) string {
	if len(detail) <= MaxCauseDetail {
		return detail
	}
	return detail[:MaxCauseDetail]
}

// CauseReceipt is the structured cancellation receipt exchanged across hops.
//
// It deliberately has no metadata field: policy-controlled metadata (auth
// headers, hop-by-hop headers, credentials) can never travel inside a
// cancellation receipt. Direct is the reason this hop committed; Root is the
// reason the chain started; Origin names the call where Root happened; Hop
// names the call that stores this copy. AtHop replaces only Direct/Hop, so
// propagation does not grow with ancestry depth.
type CauseReceipt struct {
	ID     CauseID   `json:"id"`
	Direct CauseKind `json:"direct"`
	Root   CauseKind `json:"root"`
	Origin CallID    `json:"origin,omitempty"`
	Hop    CallID    `json:"hop,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

// NewCauseReceipt starts a causal chain at origin with the given root cause.
func NewCauseReceipt(origin CallID, cause CauseKind, detail string) CauseReceipt {
	cause = cause.Normalize()
	return CauseReceipt{
		ID:     NewCauseID(origin, cause),
		Direct: cause,
		Root:   cause,
		Origin: origin,
		Hop:    origin,
		Detail: BoundCauseDetail(detail),
	}
}

// Normalize fills the fields a receipt needs to be self-describing. It is used
// at trust boundaries and by the arbiter; constructors already produce
// normalized receipts.
func (r CauseReceipt) Normalize() CauseReceipt {
	if !r.Direct.Valid() && r.Root.Valid() {
		r.Direct = r.Root
	}
	if !r.Root.Valid() && r.Direct.Valid() {
		r.Root = r.Direct
	}
	if r.ID == "" && r.Direct.Valid() {
		origin := r.Origin
		if origin == "" {
			origin = r.Hop
		}
		r.ID = NewCauseID(origin, r.Direct)
	}
	r.Detail = BoundCauseDetail(r.Detail)
	return r
}

// AtHop returns the receipt as observed by hop, which was canceled by an
// ancestor. Root, Origin and ID are preserved: that is what lets a failed
// branch and an observe event name the same causal chain.
func (r CauseReceipt) AtHop(hop CallID, direct CauseKind, detail string) CauseReceipt {
	out := r.Normalize()
	if direct.Valid() {
		out.Direct = direct
	}
	out.Hop = hop
	out.Detail = BoundCauseDetail(detail)
	return out
}

func (r CauseReceipt) Validate() error {
	if !r.Direct.Valid() || !r.Root.Valid() {
		return fmt.Errorf("%w: direct=%d root=%d", ErrInvalidCause, r.Direct, r.Root)
	}
	if r.ID == "" {
		return ErrInvalidCauseID
	}
	if len(r.Detail) > MaxCauseDetail {
		return ErrCauseDetailTooLong
	}
	return nil
}

// CancelStatus maps a receipt to the status code that an observing hop
// reports. The receipt still distinguishes the direct reason from the root.
func (r CauseReceipt) CancelStatus(message string) Status {
	code := CodeCanceled
	switch r.Root {
	case CauseDeadline:
		code = CodeDeadlineExceeded
	case CauseTransport:
		code = CodeUnavailable
	}
	if message == "" {
		message = "canceled by ancestor"
	}
	return ErrorStatus(code, BoundCauseDetail(message))
}

// Normalize maps the zero value to an invalid kind and keeps the enumeration
// in range. It exists so callers cannot accidentally build a receipt with a
// garbage cause by passing an arbitrary integer.
func (c CauseKind) Normalize() CauseKind {
	if c.Valid() {
		return c
	}
	return 0
}

// CauseError carries a receipt through context cancellation. context.Cause
// exposes it to retry loops and bridge branches without a side channel.
type CauseError struct {
	Receipt CauseReceipt
}

func (e *CauseError) Error() string {
	if e == nil {
		return "canceled"
	}
	if e.Receipt.Detail != "" {
		return "canceled: " + e.Receipt.Detail
	}
	if e.Receipt.Root.Valid() {
		return "canceled: " + e.Receipt.Root.String()
	}
	return "canceled"
}

func NewCauseError(receipt CauseReceipt) *CauseError {
	return &CauseError{Receipt: receipt.Normalize()}
}

type causeContextKey struct{}

// WithCauseReceipt attaches a receipt to a context branch. Cancellation causes
// set via context.WithCancelCause are also recognized by
// CauseReceiptFromContext.
func WithCauseReceipt(ctx context.Context, receipt CauseReceipt) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, causeContextKey{}, receipt.Normalize())
}

// CauseReceiptFromContext returns the receipt that explains why ctx is done.
func CauseReceiptFromContext(ctx context.Context) (CauseReceipt, bool) {
	if ctx == nil {
		return CauseReceipt{}, false
	}
	if err := context.Cause(ctx); err != nil {
		var causeErr *CauseError
		if errors.As(err, &causeErr) && causeErr != nil {
			if receipt := causeErr.Receipt.Normalize(); receipt.ID != "" {
				return receipt, true
			}
		}
	}
	if receipt, ok := ctx.Value(causeContextKey{}).(CauseReceipt); ok {
		return receipt.Normalize(), true
	}
	return CauseReceipt{}, false
}
