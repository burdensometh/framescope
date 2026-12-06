package observe

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"framescope/protocol"
)

// This file implements the recoverable streaming migration from the committed
// v1 JSONL event format (where trailer and final are separate records) to the
// v2 event stream, in which a call's completion is a single KindFinal fact
// carrying the absorbed trailer information.
//
// Recovery model
// --------------
// The migrator processes the source line by line and commits a Checkpoint
// (the watermark) after every source line whose transformed events have been
// handed to the Sink. A failure between two commit points leaves the
// watermark at the last fully committed line; the next Run re-reads the
// source and skips exactly the watermarked lines. Every emitted event carries
// its original per-call sequence, so a destination backed by *Log rejects
// re-delivery of an already applied sequence and a repeated Run can never
// produce a second final.
//
// Snapshot equivalence
// --------------------
// BuildSnapshot orders events by (call, sequence). The transform is a pure
// function of the ordered v1 records and never renumbers a call: the merged
// completion keeps the final record's sequence and the absorbed trailer keeps
// none of its own (its tags and byte count ride on the final). Consequently
// any interleaving of migrated backfill with live v2 events that share the
// per-call sequence space converges to the same snapshot as one complete
// replay of the whole history.

const CheckpointFormatVersion = 1

// ErrAlreadyApplied is returned by idempotent sinks (notably LogSink) when an
// event has already been applied to the destination. The migrator treats it
// as successful delivery so a resumed or repeated run advances the watermark
// instead of failing.
var ErrAlreadyApplied = errors.New("observe: migration event already applied")

// ---------------------------------------------------------------------------
// Watermark / checkpoint
// ---------------------------------------------------------------------------

// Checkpoint is the durable resume point of a migration run. It records the
// last fully processed source line and, per call, the highest legacy sequence
// seen, the emitted final sequence and any trailer held pending its final.
type Checkpoint struct {
	Format     int                      `json:"format"`
	RunID      string                   `json:"run_id"`
	Source     string                   `json:"source,omitempty"`
	Line       int                      `json:"line"`
	Offset     int64                    `json:"offset"`
	Records    uint64                   `json:"records"`
	Emitted    uint64                   `json:"emitted"`
	Duplicates uint64                   `json:"duplicates,omitempty"`
	Calls      map[string]*CallProgress `json:"calls,omitempty"`
	Done       bool                     `json:"done"`
	StartedAt  time.Time                `json:"started_at"`
	UpdatedAt  time.Time                `json:"updated_at"`
}

// CallProgress is the per-call slice of a Checkpoint.
type CallProgress struct {
	LastSeq   uint64 `json:"last_seq"`
	FinalSeq  uint64 `json:"final_seq,omitempty"`
	Finalized bool   `json:"finalized"`
	Pending   *Event `json:"pending,omitempty"`
}

// Clone returns a deep copy so callers may mutate the checkpoint without
// aliasing the store's copy.
func (c *Checkpoint) Clone() *Checkpoint {
	if c == nil {
		return nil
	}
	out := *c
	if c.Calls != nil {
		out.Calls = make(map[string]*CallProgress, len(c.Calls))
		for id, p := range c.Calls {
			if p == nil {
				out.Calls[id] = nil
				continue
			}
			pc := *p
			if p.Pending != nil {
				pending := p.Pending.Clone()
				pc.Pending = &pending
			}
			out.Calls[id] = &pc
		}
	}
	return &out
}

// CheckpointStore persists the migration watermark.
type CheckpointStore interface {
	// LoadCheckpoint returns nil, nil when no checkpoint exists yet.
	LoadCheckpoint() (*Checkpoint, error)
	// SaveCheckpoint atomically replaces the stored watermark.
	SaveCheckpoint(*Checkpoint) error
}

// Watermark is an alias for Checkpoint, matching the "watermark" vocabulary
// used by the migration contract.
type Watermark = Checkpoint

// WatermarkStore is an alias for CheckpointStore.
type WatermarkStore = CheckpointStore

// MemoryCheckpoint keeps the watermark in process memory. It is intended for
// tests and one-shot migrations.
type MemoryCheckpoint struct {
	mu sync.Mutex
	cp *Checkpoint
}

func NewMemoryCheckpoint() *MemoryCheckpoint { return &MemoryCheckpoint{} }

// NewMemoryWatermark is an alias-style constructor for NewMemoryCheckpoint.
func NewMemoryWatermark() *MemoryCheckpoint { return NewMemoryCheckpoint() }

func (m *MemoryCheckpoint) LoadCheckpoint() (*Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cp == nil {
		return nil, nil
	}
	return m.cp.Clone(), nil
}

func (m *MemoryCheckpoint) SaveCheckpoint(cp *Checkpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cp = cp.Clone()
	return nil
}

// FileCheckpoint persists the watermark as indented JSON via a temp file plus
// atomic rename, so a crash never leaves a half-written checkpoint.
type FileCheckpoint struct {
	path string
	mu   sync.Mutex
}

func NewFileCheckpoint(path string) *FileCheckpoint { return &FileCheckpoint{path: path} }

// NewFileWatermark is an alias-style constructor for NewFileCheckpoint.
func NewFileWatermark(path string) *FileCheckpoint { return NewFileCheckpoint(path) }

func (f *FileCheckpoint) Path() string { return f.path }

func (f *FileCheckpoint) LoadCheckpoint() (*Checkpoint, error) {
	data, err := os.ReadFile(f.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var cp Checkpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return nil, fmt.Errorf("observe: parse checkpoint %q: %w", f.path, err)
	}
	return &cp, nil
}

func (f *FileCheckpoint) SaveCheckpoint(cp *Checkpoint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return fmt.Errorf("observe: marshal checkpoint: %w", err)
	}
	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("observe: checkpoint directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".framescope-checkpoint-*.tmp")
	if err != nil {
		return fmt.Errorf("observe: create checkpoint temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("observe: write checkpoint: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("observe: sync checkpoint: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("observe: close checkpoint: %w", err)
	}
	if err := os.Rename(tmpName, f.path); err != nil {
		return fmt.Errorf("observe: replace checkpoint: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Sinks
// ---------------------------------------------------------------------------

// Sink receives canonical v2 events emitted by the migrator.
type Sink interface {
	AppendMigrated(Event) error
}

// LogSink delivers migrated events to an existing *Log. The Log's per-call
// monotonic sequence guard and single-final guard make repeated delivery
// idempotent: a rejected Append is reported as ErrAlreadyApplied.
type LogSink struct {
	Log *Log
}

func NewLogSink(log *Log) *LogSink { return &LogSink{Log: log} }

func (s *LogSink) AppendMigrated(event Event) error {
	if s.Log == nil {
		return errors.New("observe: LogSink has no Log")
	}
	if s.Log.Append(event) {
		return nil
	}
	return ErrAlreadyApplied
}

// JSONLSink streams v2 events as one JSON object per line.
type JSONLSink struct {
	mu sync.Mutex
	w  io.Writer
}

func NewJSONLSink(w io.Writer) *JSONLSink { return &JSONLSink{w: w} }

func (s *JSONLSink) AppendMigrated(event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	event.Version = 2
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("observe: encode migrated event: %w", err)
	}
	payload = append(payload, '\n')
	if err := fs09WriteAll(s.w, payload); err != nil {
		return fmt.Errorf("observe: write migrated event: %w", err)
	}
	return nil
}

func fs09WriteAll(w io.Writer, data []byte) error {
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

// SliceSink collects migrated events in emission order.
type SliceSink struct {
	mu     sync.Mutex
	events []Event
}

func NewSliceSink() *SliceSink { return &SliceSink{} }

func (s *SliceSink) AppendMigrated(event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event.Clone())
	return nil
}

// Events returns a clone of the collected events in emission order.
func (s *SliceSink) Events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Event, len(s.events))
	for i := range s.events {
		out[i] = s.events[i].Clone()
	}
	return out
}

// EventIdentity is the stable dedup key of a migrated event: its call, its
// preserved per-call sequence and its kind.
func EventIdentity(e Event) string {
	return string(e.Call) + "\x00" + strconv.FormatUint(e.Sequence, 10) + "\x00" + string(e.Kind)
}

// DedupSink suppresses repeated delivery of the same event identity to an
// inner sink. It makes at-least-once delivery safe for writers that do not
// themselves enforce sequence uniqueness.
type DedupSink struct {
	inner Sink
	mu    sync.Mutex
	seen  map[string]struct{}
}

func NewDedupSink(inner Sink) *DedupSink {
	return &DedupSink{inner: inner, seen: make(map[string]struct{})}
}

// Seed pre-registers identities already present in the destination (for
// example events found while scanning an existing v2 output file).
func (d *DedupSink) Seed(identities ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, id := range identities {
		d.seen[id] = struct{}{}
	}
}

func (d *DedupSink) AppendMigrated(event Event) error {
	key := EventIdentity(event)
	d.mu.Lock()
	if _, ok := d.seen[key]; ok {
		d.mu.Unlock()
		return ErrAlreadyApplied
	}
	d.mu.Unlock()
	if err := d.inner.AppendMigrated(event); err != nil {
		return err
	}
	d.mu.Lock()
	d.seen[key] = struct{}{}
	d.mu.Unlock()
	return nil
}

// ---------------------------------------------------------------------------
// v1 -> v2 completion collapse
// ---------------------------------------------------------------------------

// fs09CompletionCollapser turns the v1 write pattern (trailer record followed by
// a final record) into the single v2 completion fact. It is streaming and
// deterministic: the decision for a trailer is made when the next record of
// the same call arrives or at end of stream.
type fs09CompletionCollapser struct {
	pending   map[protocol.CallID]Event
	finalized map[protocol.CallID]bool
	finalSeq  map[protocol.CallID]uint64
	dupFinals int
}

func fs09NewCompletionCollapser() *fs09CompletionCollapser {
	return &fs09CompletionCollapser{
		pending:   make(map[protocol.CallID]Event),
		finalized: make(map[protocol.CallID]bool),
		finalSeq:  make(map[protocol.CallID]uint64),
	}
}

func (c *fs09CompletionCollapser) seed(calls map[string]*CallProgress) {
	for id, progress := range calls {
		call := protocol.CallID(id)
		if progress == nil {
			continue
		}
		if progress.Finalized {
			c.finalized[call] = true
			c.finalSeq[call] = progress.FinalSeq
		}
		if progress.Pending != nil {
			c.pending[call] = progress.Pending.Clone()
		}
	}
}

// Accept feeds one v1-derived event and returns the zero or more canonical
// v2 events it produces. At most one event is returned per input record.
func (c *fs09CompletionCollapser) Accept(event Event) []Event {
	var out []Event
	// A held trailer for this call is released before any later non-final
	// record of the same call, preserving per-call order and never dropping
	// trailer data.
	if held, ok := c.pending[event.Call]; ok && event.Kind != KindFinal {
		out = append(out, held.Clone())
		delete(c.pending, event.Call)
	}
	switch event.Kind {
	case KindTrailer:
		// The trailer is absorbed into the following final when one exists.
		c.pending[event.Call] = event.Clone()
		return out
	case KindFinal:
		merged := event.Clone()
		if held, ok := c.pending[event.Call]; ok {
			fs09MergeTrailerIntoFinal(&merged, held)
			delete(c.pending, event.Call)
		}
		if c.finalized[event.Call] {
			// A malformed source carrying more than one final still yields
			// exactly one completion fact.
			c.dupFinals++
			return out
		}
		c.finalized[event.Call] = true
		c.finalSeq[event.Call] = merged.Sequence
		return append(out, merged)
	default:
		return append(out, event.Clone())
	}
}

// Flush releases trailers that never received a final (the legacy log ends
// while the call's completion is unknown). They are preserved as ordinary
// KindTrailer v2 events rather than synthesized into a fake final.
func (c *fs09CompletionCollapser) Flush() []Event {
	if len(c.pending) == 0 {
		return nil
	}
	calls := make([]protocol.CallID, 0, len(c.pending))
	for call := range c.pending {
		calls = append(calls, call)
	}
	sort.Slice(calls, func(i, j int) bool {
		if calls[i] != calls[j] {
			return calls[i] < calls[j]
		}
		return c.pending[calls[i]].Sequence < c.pending[calls[j]].Sequence
	})
	out := make([]Event, 0, len(calls))
	for _, call := range calls {
		out = append(out, c.pending[call].Clone())
		delete(c.pending, call)
	}
	return out
}

// fs09MergeTrailerIntoFinal absorbs the split v1 trailer record into the single
// v2 final fact. All trailer tags are retained (final tags win on key
// collision because the completion fact is authoritative) and the trailer's
// byte count is carried on the merged event.
func fs09MergeTrailerIntoFinal(final *Event, trailer Event) {
	if len(trailer.Labels) > 0 {
		if final.Labels == nil {
			final.Labels = make(map[string]string, len(trailer.Labels))
		}
		for key, value := range trailer.Labels {
			if _, exists := final.Labels[key]; !exists {
				final.Labels[key] = value
			}
		}
	}
	final.Bytes += trailer.Bytes
}

func fs09LegacyRecordToEvent(record legacyV1) Event {
	event := Event{
		Version:  2,
		Call:     protocol.CallID(record.Call),
		Parent:   protocol.CallID(record.Parent),
		Sequence: record.Seq,
		At:       time.UnixMilli(record.UnixMS),
		Kind:     Kind(record.Type),
		Bytes:    record.Bytes,
	}
	if len(record.Tags) > 0 {
		event.Labels = make(map[string]string, len(record.Tags))
		for key, value := range record.Tags {
			event.Labels[key] = value
		}
	}
	if record.Code != "" {
		event.Status = DecodeLegacyStatus(record.Code, record.Text)
	}
	return event
}

// MigrateV1Events applies the trailer/final collapse to an already decoded
// sequence of v1 events and returns the canonical v2 events. It is the pure
// complete-replay oracle used by snapshot-equivalence checks. Sequence
// numbers and all labels/status information are preserved.
func MigrateV1Events(events []Event) []Event {
	collapser := fs09NewCompletionCollapser()
	out := make([]Event, 0, len(events))
	for _, event := range events {
		out = append(out, collapser.Accept(event)...)
	}
	out = append(out, collapser.Flush()...)
	for i := range out {
		out[i].Version = 2
	}
	return out
}

// MigrateV1JSONL reads a complete v1 JSONL stream and returns the canonical
// v2 events in emission order. It is a convenience wrapper around Migrator
// with an in-memory checkpoint and sink.
func MigrateV1JSONL(r io.Reader) ([]Event, error) {
	sink := NewSliceSink()
	if _, err := NewMigrator(r, sink, NewMemoryCheckpoint()).Run(context.Background()); err != nil {
		return nil, err
	}
	return sink.Events(), nil
}

// MigrateV1ToV2Writer streams a v1 JSONL reader through the migration and
// writes canonical v2 JSONL to w. No checkpoint is persisted; use Migrator
// directly for resumable runs.
func MigrateV1ToV2Writer(r io.Reader, w io.Writer) (*Report, error) {
	return NewMigrator(r, NewJSONLSink(w), NewMemoryCheckpoint()).Run(context.Background())
}

// ---------------------------------------------------------------------------
// Streaming line reader with source coordinates
// ---------------------------------------------------------------------------

type fs09V1Line struct {
	data  []byte
	line  int
	start int64
	end   int64
}

type fs09V1LineReader struct {
	r      *bufio.Reader
	offset int64
	lineNo int
}

func fs09NewV1LineReader(r io.Reader) *fs09V1LineReader {
	return &fs09V1LineReader{r: bufio.NewReaderSize(r, 1<<20)}
}

func (lr *fs09V1LineReader) Next() (*fs09V1Line, error) {
	start := lr.offset
	raw, err := lr.r.ReadBytes('\n')
	if len(raw) > 0 {
		lr.offset += int64(len(raw))
	}
	lr.lineNo++
	data := raw
	if len(data) > 0 && data[len(data)-1] == '\n' {
		data = data[:len(data)-1]
		if len(data) > 0 && data[len(data)-1] == '\r' {
			data = data[:len(data)-1]
		}
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			if len(bytes.TrimSpace(data)) == 0 {
				return nil, io.EOF
			}
			return &fs09V1Line{data: append([]byte(nil), data...), line: lr.lineNo, start: start, end: lr.offset}, nil
		}
		return nil, err
	}
	return &fs09V1Line{data: append([]byte(nil), data...), line: lr.lineNo, start: start, end: lr.offset}, nil
}

// skip discards the first n physical lines. It is the resume mechanism for
// readers that cannot seek: the checkpoint's Line watermark names exactly the
// number of lines already committed.
func (lr *fs09V1LineReader) skip(n int) error {
	for i := 0; i < n; i++ {
		if _, err := lr.Next(); err != nil {
			return fmt.Errorf("observe: seek watermark line %d: %w", i+1, err)
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Migrator
// ---------------------------------------------------------------------------

// UnknownCode describes a v1 status code spelling that could not be mapped
// to a known protocol code and was preserved verbatim.
type UnknownCode struct {
	Call     protocol.CallID `json:"call"`
	Sequence uint64          `json:"sequence"`
	Code     string          `json:"code"`
	Line     int             `json:"line"`
}

// CallReport summarizes one call in a migration Report.
type CallReport struct {
	Call      protocol.CallID `json:"call"`
	LastSeq   uint64          `json:"last_sequence"`
	FinalSeq  uint64          `json:"final_sequence,omitempty"`
	Finalized bool            `json:"finalized"`
	Pending   bool            `json:"pending_trailer"`
}

// Report is the outcome of a migration Run.
type Report struct {
	RunID         string            `json:"run_id"`
	Source        string            `json:"source,omitempty"`
	Lines         int               `json:"lines"`
	Records       uint64            `json:"records"`
	Emitted       uint64            `json:"emitted"`
	Duplicates    uint64            `json:"duplicates"`
	DroppedFinals int               `json:"dropped_duplicate_finals,omitempty"`
	Calls         []CallReport      `json:"calls"`
	UnknownCodes  []UnknownCode     `json:"unknown_codes,omitempty"`
	Unresolved    []protocol.CallID `json:"unresolved_trailers,omitempty"`
	Done          bool              `json:"done"`
	Checkpoint    *Checkpoint       `json:"checkpoint,omitempty"`
}

// Hooks lets callers observe or inject failures at migration boundaries.
type Hooks struct {
	// BeforeEmit is called with each canonical event immediately before it is
	// written to the sink. Returning an error aborts the current line before
	// the watermark advances; the run can be resumed from the checkpoint.
	BeforeEmit func(event Event, line int) error
	// OnCheckpoint is called after every durable watermark save.
	OnCheckpoint func(cp *Checkpoint)
}

type fs09MigratorConfig struct {
	sourceName string
	hooks      Hooks
	now        func() time.Time
}

// Option configures a Migrator.
type Option func(*fs09MigratorConfig)

// WithSourceName records the source identifier (typically a file name) in the
// checkpoint and report.
func WithSourceName(name string) Option {
	return func(c *fs09MigratorConfig) { c.sourceName = name }
}

// WithHooks installs migration hooks (fault injection, observation).
func WithHooks(hooks Hooks) Option {
	return func(c *fs09MigratorConfig) { c.hooks = hooks }
}

// WithNow overrides the clock used for checkpoint timestamps.
func WithNow(now func() time.Time) Option {
	return func(c *fs09MigratorConfig) {
		if now != nil {
			c.now = now
		}
	}
}

// Migrator performs one recoverable streaming migration from a v1 JSONL
// reader into a Sink, persisting its watermark through a CheckpointStore.
type Migrator struct {
	src   io.Reader
	sink  Sink
	store CheckpointStore
	cfg   fs09MigratorConfig
}

// Migration is an alias for Migrator.
type Migration = Migrator

// NewMigrator builds a Migrator. A nil store uses an in-memory checkpoint.
func NewMigrator(src io.Reader, sink Sink, store CheckpointStore, opts ...Option) *Migrator {
	cfg := fs09MigratorConfig{now: time.Now}
	for _, opt := range opts {
		opt(&cfg)
	}
	if store == nil {
		store = NewMemoryCheckpoint()
	}
	return &Migrator{src: src, sink: sink, store: store, cfg: cfg}
}

// NewMigration is an alias-style constructor for NewMigrator.
func NewMigration(src io.Reader, sink Sink, store CheckpointStore, opts ...Option) *Migrator {
	return NewMigrator(src, sink, store, opts...)
}

// NewLogMigrator builds a Migrator that delivers canonical v2 events directly
// into an existing *Log. The Log's sequence and final guards provide
// idempotent re-delivery; pass a FileCheckpoint for resumable runs or
// NewMemoryCheckpoint for one-shot/in-memory use.
func NewLogMigrator(src io.Reader, log *Log, store CheckpointStore, opts ...Option) *Migrator {
	return NewMigrator(src, NewLogSink(log), store, opts...)
}

// MigrateLog is the package-level convenience for migrating a v1 reader into
// a *Log with a checkpoint store.
func MigrateLog(ctx context.Context, src io.Reader, log *Log, store CheckpointStore, opts ...Option) (*Report, error) {
	return NewLogMigrator(src, log, store, opts...).Run(ctx)
}

// Migrate runs the migrator. It is an alias for Run.
func (m *Migrator) Migrate(ctx context.Context) (*Report, error) { return m.Run(ctx) }

// Migrate is the package-level convenience entry point.
func Migrate(ctx context.Context, src io.Reader, sink Sink, store CheckpointStore, opts ...Option) (*Report, error) {
	return NewMigrator(src, sink, store, opts...).Run(ctx)
}

// Run executes (or resumes) the migration. A completed checkpoint makes Run a
// successful idempotent no-op: no event is re-emitted and no second final is
// produced.
func (m *Migrator) Run(ctx context.Context) (*Report, error) {
	if m.src == nil {
		return nil, errors.New("observe: migrator requires a v1 source reader")
	}
	if m.sink == nil {
		return nil, errors.New("observe: migrator requires a sink")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	cp, err := m.store.LoadCheckpoint()
	if err != nil {
		return nil, fmt.Errorf("observe: load watermark: %w", err)
	}
	if cp == nil {
		cp = &Checkpoint{
			Format:    CheckpointFormatVersion,
			RunID:     fs09NewRunID(),
			Source:    m.cfg.sourceName,
			Calls:     make(map[string]*CallProgress),
			StartedAt: m.cfg.now(),
		}
	} else if cp.Format != CheckpointFormatVersion {
		return nil, fmt.Errorf("observe: unsupported checkpoint format %d", cp.Format)
	}
	if cp.Calls == nil {
		cp.Calls = make(map[string]*CallProgress)
	}

	report := &Report{RunID: cp.RunID, Source: cp.Source, Checkpoint: cp.Clone()}
	if cp.Done {
		report.Done = true
		report.Lines = cp.Line
		report.Records = cp.Records
		report.Emitted = cp.Emitted
		report.Duplicates = cp.Duplicates
		report.Calls = fs09BuildCallReports(cp)
		return report, nil
	}

	collapser := fs09NewCompletionCollapser()
	collapser.seed(cp.Calls)
	reader := fs09NewV1LineReader(m.src)
	if cp.Line > 0 {
		if err := reader.skip(cp.Line); err != nil {
			return report, err
		}
	}

	unknownCodes := make([]UnknownCode, 0)
	addUnknown := func(line int, event Event, code string) {
		unknownCodes = append(unknownCodes, UnknownCode{Call: event.Call, Sequence: event.Sequence, Code: code, Line: line})
	}

	for {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		line, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return report, err
		}
		if len(bytes.TrimSpace(line.data)) == 0 {
			continue
		}

		var record legacyV1
		if err := json.Unmarshal(line.data, &record); err != nil {
			return report, fmt.Errorf("observe: v1 line %d: %w", line.line, err)
		}
		if record.Code != "" {
			raw := strings.TrimSpace(record.Code)
			if _, known := fs09KnownLegacyCode(raw); !known {
				if _, numeric := fs09ParseNumericCode(raw); !numeric {
					addUnknown(line.line, fs09LegacyRecordToEvent(record), raw)
				}
			}
		}

		event := fs09LegacyRecordToEvent(record)
		produced := collapser.Accept(event)
		for _, out := range produced {
			if err := m.emit(ctx, out, line.line, cp); err != nil {
				return report, err
			}
		}

		// The line's transform and delivery are complete: advance the
		// watermark and persist the per-call progress (including any trailer
		// now held for the next record).
		cp.Line = line.line
		cp.Offset = line.end
		cp.Records++
		m.updateCallProgress(cp, collapser, event)
		cp.UpdatedAt = m.cfg.now()
		if err := m.store.SaveCheckpoint(cp.Clone()); err != nil {
			return report, fmt.Errorf("observe: persist watermark at line %d: %w", line.line, err)
		}
		if m.cfg.hooks.OnCheckpoint != nil {
			m.cfg.hooks.OnCheckpoint(cp.Clone())
		}
	}

	// End of source: preserve trailers whose final never arrived as ordinary
	// v2 trailer events (the call stays in its unknown/uncompleted state).
	unresolved := make([]protocol.CallID, 0)
	for _, orphan := range collapser.Flush() {
		unresolved = append(unresolved, orphan.Call)
		if err := m.emit(ctx, orphan, cp.Line, cp); err != nil {
			return report, err
		}
		progress := cp.Calls[string(orphan.Call)]
		if progress != nil {
			progress.Pending = nil
		}
		cp.UpdatedAt = m.cfg.now()
		if err := m.store.SaveCheckpoint(cp.Clone()); err != nil {
			return report, fmt.Errorf("observe: persist orphan trailer watermark: %w", err)
		}
		if m.cfg.hooks.OnCheckpoint != nil {
			m.cfg.hooks.OnCheckpoint(cp.Clone())
		}
	}

	cp.Done = true
	cp.UpdatedAt = m.cfg.now()
	if err := m.store.SaveCheckpoint(cp.Clone()); err != nil {
		return report, fmt.Errorf("observe: persist completion watermark: %w", err)
	}

	report.Lines = cp.Line
	report.Records = cp.Records
	report.Emitted = cp.Emitted
	report.Duplicates = cp.Duplicates
	report.DroppedFinals = collapser.dupFinals
	report.Calls = fs09BuildCallReports(cp)
	report.UnknownCodes = unknownCodes
	report.Unresolved = unresolved
	report.Done = true
	report.Checkpoint = cp.Clone()
	return report, nil
}

func (m *Migrator) emit(ctx context.Context, event Event, line int, cp *Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.cfg.hooks.BeforeEmit != nil {
		if err := m.cfg.hooks.BeforeEmit(event.Clone(), line); err != nil {
			return fmt.Errorf("observe: migration hook at line %d: %w", line, err)
		}
	}
	err := m.sink.AppendMigrated(event.Clone())
	if errors.Is(err, ErrAlreadyApplied) {
		cp.Duplicates++
		return nil
	}
	if err != nil {
		return fmt.Errorf("observe: append event for line %d: %w", line, err)
	}
	cp.Emitted++
	return nil
}

func (m *Migrator) updateCallProgress(cp *Checkpoint, collapser *fs09CompletionCollapser, event Event) {
	id := string(event.Call)
	progress := cp.Calls[id]
	if progress == nil {
		progress = &CallProgress{}
		cp.Calls[id] = progress
	}
	if event.Sequence > progress.LastSeq {
		progress.LastSeq = event.Sequence
	}
	if seq, ok := collapser.finalSeq[event.Call]; ok {
		progress.Finalized = true
		progress.FinalSeq = seq
	}
	if held, ok := collapser.pending[event.Call]; ok {
		pending := held.Clone()
		progress.Pending = &pending
	} else {
		progress.Pending = nil
	}
}

func fs09BuildCallReports(cp *Checkpoint) []CallReport {
	if len(cp.Calls) == 0 {
		return nil
	}
	ids := make([]string, 0, len(cp.Calls))
	for id := range cp.Calls {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]CallReport, 0, len(ids))
	for _, id := range ids {
		p := cp.Calls[id]
		report := CallReport{Call: protocol.CallID(id)}
		if p != nil {
			report.LastSeq = p.LastSeq
			report.FinalSeq = p.FinalSeq
			report.Finalized = p.Finalized
			report.Pending = p.Pending != nil
		}
		out = append(out, report)
	}
	return out
}

func fs09ParseNumericCode(text string) (uint64, bool) {
	n, err := strconv.ParseUint(strings.TrimSpace(text), 10, 16)
	if err != nil {
		return 0, false
	}
	return n, true
}

func fs09NewRunID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "run-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return "run-" + hex.EncodeToString(raw[:])
}
