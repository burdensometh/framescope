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

// Bag is immutable and safe for concurrent readers.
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
	vals := b.values[normalize(key)]
	out := make([]Value, len(vals))
	for i := range vals {
		out[i] = vals[i].Clone()
	}
	return out
}

func (b Bag) First(key string) (Value, bool) {
	vals := b.values[normalize(key)]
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

// AddValue inserts a pre-classified value without re-deriving the Binary flag.
// Binary bytes are copied verbatim; no textual or base64 conversion occurs.
func (b *Builder) AddValue(key string, value Value) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return ErrSealed
	}
	key = normalize(key)
	if err := validate(key, value.Bytes); err != nil {
		return err
	}
	if b.size+len(key)+len(value.Bytes) > b.maxSize {
		return ErrLimit
	}
	b.values[key] = append(b.values[key], value.Clone())
	b.size += len(key) + len(value.Bytes)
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

func (b *Builder) Seal() Bag {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sealed = true
	return cloneMap(b.values, b.size)
}

func (b *Builder) Snapshot() Bag {
	b.mu.Lock()
	defer b.mu.Unlock()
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
