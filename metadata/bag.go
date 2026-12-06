package metadata

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"framescope/protocol"
)

var (
	ErrSealed       = errors.New("metadata: builder sealed")
	ErrReservedKey  = errors.New("metadata: reserved key")
	ErrLimit        = errors.New("metadata: size limit exceeded")
	ErrInvalidValue = errors.New("metadata: invalid value")
)

type Value struct {
	Bytes  []byte
	Binary bool
}

func (v Value) Clone() Value {
	return Value{Bytes: append([]byte(nil), v.Bytes...), Binary: v.Binary}
}

func (v Value) String() string {
	if v.Binary {
		return fmt.Sprintf("<%d binary bytes>", len(v.Bytes))
	}
	return string(v.Bytes)
}

// Bag is immutable and safe for concurrent readers. A Bag never owns mutable
// payloads: every value it references is treated as read-only, so Bags (and the
// maps backing them) may be shared freely without copying bytes. Callers can
// only reach the payloads through accessors that hand back clones, so a slice
// returned by the legacy API can never mutate internal state.
type Bag struct {
	values map[string][]Value
	size   int
}

func Empty() Bag { return Bag{values: map[string][]Value{}} }

func FromEntries(entries []protocol.MetadataEntry) (Bag, error) {
	b := NewBuilder(128 << 10)
	for _, e := range entries {
		if err := b.Add(e.Key, e.Value); err != nil {
			return Bag{}, err
		}
	}
	return b.Seal(), nil
}

func (b Bag) Len() int  { return len(b.values) }
func (b Bag) Size() int { return b.size }

func (b Bag) Get(key string) []Value {
	vals := b.peek(normalize(key))
	out := make([]Value, len(vals))
	for i := range vals {
		out[i] = vals[i].Clone()
	}
	return out
}

// peek returns the internal values without copying. Callers MUST treat the
// returned slice and every Value in it as strictly read-only.
func (b Bag) peek(key string) []Value { return b.values[key] }

// forEach runs fn for every value in sorted key order. The values handed to fn
// are shared internals and must not be mutated or retained beyond the callback
// by in-package callers that rely on copy-free sharing.
func (b Bag) forEach(fn func(key string, vals []Value)) {
	for _, key := range b.Keys() {
		fn(key, b.values[key])
	}
}

func (b Bag) First(key string) (Value, bool) {
	vals := b.peek(normalize(key))
	if len(vals) == 0 {
		return Value{}, false
	}
	return vals[0].Clone(), true
}

func (b Bag) Keys() []string {
	keys := make([]string, 0, len(b.values))
	for key := range b.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (b Bag) Entries() []protocol.MetadataEntry {
	var out []protocol.MetadataEntry
	for _, key := range b.Keys() {
		for _, val := range b.values[key] {
			out = append(out, protocol.MetadataEntry{Key: key, Value: append([]byte(nil), val.Bytes...)})
		}
	}
	return out
}

func (b Bag) Equal(other Bag) bool {
	if b.size != other.size || len(b.values) != len(other.values) {
		return false
	}
	for key, left := range b.values {
		right := other.values[key]
		if len(left) != len(right) {
			return false
		}
		for i := range left {
			if left[i].Binary != right[i].Binary || !bytes.Equal(left[i].Bytes, right[i].Bytes) {
				return false
			}
		}
	}
	return true
}

type Builder struct {
	mu      sync.Mutex
	values  map[string][]Value
	size    int
	maxSize int
	sealed  bool
	// sealedBag is the Bag produced by Seal. The builder keeps a reference so
	// Snapshot after sealing shares the same immutable map instead of copying.
	sealedBag Bag
}

func NewBuilder(maxSize int) *Builder {
	if maxSize <= 0 {
		maxSize = 128 << 10
	}
	return &Builder{values: make(map[string][]Value), maxSize: maxSize}
}

func (b *Builder) Add(key string, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return ErrSealed
	}
	key = normalize(key)
	if err := validate(key, value); err != nil {
		return err
	}
	if b.size+len(key)+len(value) > b.maxSize {
		return ErrLimit
	}
	val := Value{Bytes: append([]byte(nil), value...), Binary: strings.HasSuffix(key, "-bin")}
	b.values[key] = append(b.values[key], val)
	b.size += len(key) + len(value)
	return nil
}

func (b *Builder) Set(key string, values ...[]byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return ErrSealed
	}
	key = normalize(key)
	newSize := b.size
	for _, old := range b.values[key] {
		newSize -= len(key) + len(old.Bytes)
	}
	prepared := make([]Value, 0, len(values))
	for _, raw := range values {
		if err := validate(key, raw); err != nil {
			return err
		}
		newSize += len(key) + len(raw)
		prepared = append(prepared, Value{Bytes: append([]byte(nil), raw...), Binary: strings.HasSuffix(key, "-bin")})
	}
	if newSize > b.maxSize {
		return ErrLimit
	}
	b.values[key] = prepared
	b.size = newSize
	return nil
}

// addShared appends an already-immutable Value without copying its bytes. The
// caller guarantees the payload is never mutated again. The size limit is
// enforced exactly as in Add; key validation is skipped because the value
// originates from a Bag whose keys were validated when first inserted.
func (b *Builder) addShared(key string, val Value) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return ErrSealed
	}
	if b.size+len(key)+len(val.Bytes) > b.maxSize {
		return ErrLimit
	}
	b.values[key] = append(b.values[key], val)
	b.size += len(key) + len(val.Bytes)
	return nil
}

// Seal freezes the builder and returns its contents as an immutable Bag. The
// backing map and payloads are transferred to the Bag without copying: a
// sealed builder rejects every further mutation, so the shared state can never
// change underneath the Bag's readers. Late writes keep failing with ErrSealed.
func (b *Builder) Seal() Bag {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return b.sealedBag
	}
	b.sealed = true
	b.sealedBag = Bag{values: b.values, size: b.size}
	return b.sealedBag
}

// Snapshot returns an immutable point-in-time view. While the builder is still
// open it must stay writable afterwards, so the map and payloads are deep
// copied to isolate the snapshot from later Add/Set calls. After Seal the
// contents are frozen and the sealed Bag is shared directly.
func (b *Builder) Snapshot() Bag {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return b.sealedBag
	}
	return cloneMap(b.values, b.size)
}

func (b *Builder) IsSealed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sealed
}

func cloneMap(values map[string][]Value, size int) Bag {
	out := Bag{values: make(map[string][]Value, len(values)), size: size}
	for key, vals := range values {
		copied := make([]Value, len(vals))
		for i := range vals {
			copied[i] = vals[i].Clone()
		}
		out.values[key] = copied
	}
	return out
}

func normalize(key string) string { return strings.ToLower(strings.TrimSpace(key)) }

func validate(key string, value []byte) error {
	if err := protocol.ValidateMetadataKey(key); err != nil {
		return err
	}
	if strings.HasPrefix(key, ":") || strings.HasPrefix(key, "framescope-") {
		return ErrReservedKey
	}
	if !strings.HasSuffix(key, "-bin") && bytes.IndexByte(value, 0) >= 0 {
		return ErrInvalidValue
	}
	return nil
}
