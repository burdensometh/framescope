package observe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"framescope/protocol"
)

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

// fs09InterleavedV1 is a deterministic v1 JSONL stream with two calls whose
// records interleave. Each call has a split trailer+final pair; call b also
// carries an unknown symbolic code and provenance tags.
func fs09InterleavedV1() []byte {
	lines := []string{
		`{"call":"old-a","seq":1,"unix_ms":1700000000000,"type":"open","tags":{"method":"Echo","source":"gw-a"}}`,
		`{"call":"old-b","seq":1,"unix_ms":1700000000100,"type":"open","tags":{"source":"gw-b"}}`,
		`{"call":"old-a","seq":2,"unix_ms":1700000000200,"type":"message","bytes":5}`,
		`{"call":"old-b","seq":2,"unix_ms":1700000000300,"type":"header","bytes":10}`,
		`{"call":"old-a","seq":3,"unix_ms":1700000000400,"type":"trailer","bytes":7,"tags":{"x-trace":"trailer-a"}}`,
		`{"call":"old-b","seq":3,"unix_ms":1700000000500,"type":"message","bytes":4}`,
		`{"call":"old-a","seq":4,"unix_ms":1700000000600,"type":"final","code":"OK","tags":{"cause":"remote"}}`,
		`{"call":"old-b","seq":4,"unix_ms":1700000000700,"type":"half-close"}`,
		`{"call":"old-b","seq":5,"unix_ms":1700000000800,"type":"trailer","bytes":2,"tags":{"x-trace":"trailer-b","source":"trailer-b"}}`,
		`{"call":"old-b","seq":6,"unix_ms":1700000000900,"type":"final","code":"WEIRD_CODE","text":"mystery","tags":{"cause":"timeout","source":"final-b"}}`,
	}
	return []byte(strings.Join(lines, "\n") + "\n")
}

func fs09EventsByCall(events []Event, call protocol.CallID) []Event {
	var out []Event
	for _, e := range events {
		if e.Call == call {
			out = append(out, e)
		}
	}
	return out
}

func fs09CountKind(events []Event, kind Kind) int {
	n := 0
	for _, e := range events {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// ---------------------------------------------------------------------------
// Pure transform + committed sample
// ---------------------------------------------------------------------------

func TestFS09MigrationOfCommittedSampleFormsSingleFinal(t *testing.T) {
	raw, err := os.ReadFile("../testdata/v1-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeLegacyV1(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	migrated := MigrateV1Events(decoded)

	// Six v1 records (trailer seq5 + final seq6) collapse to five v2 events.
	if len(migrated) != 5 {
		t.Fatalf("len(migrated)=%d want 5: %+v", len(migrated), migrated)
	}
	seqs := make([]uint64, len(migrated))
	kinds := make([]Kind, len(migrated))
	for i, e := range migrated {
		seqs[i] = e.Sequence
		kinds[i] = e.Kind
	}
	wantSeqs := []uint64{1, 2, 3, 4, 6}
	if !reflect.DeepEqual(seqs, wantSeqs) {
		t.Fatalf("sequences=%v want %v", seqs, wantSeqs)
	}
	if fs09CountKind(migrated, KindTrailer) != 0 {
		t.Fatalf("paired trailer must be absorbed, kinds=%v", kinds)
	}
	if fs09CountKind(migrated, KindFinal) != 1 {
		t.Fatalf("exactly one final expected, kinds=%v", kinds)
	}

	final := migrated[len(migrated)-1]
	if final.Kind != KindFinal || final.Sequence != 6 {
		t.Fatalf("merged final=%+v", final)
	}
	if !final.Status.Success() || final.Status.Code != protocol.CodeOK {
		t.Fatalf("final status=%#v", final.Status)
	}
	if final.Labels["cause"] != "remote" {
		t.Fatalf("final labels=%v", final.Labels)
	}
	// The absorbed trailer's byte count (18) rides on the completion fact.
	if final.Bytes != 18 {
		t.Fatalf("merged final bytes=%d want 18", final.Bytes)
	}
	// Tags from earlier records are untouched.
	open := migrated[0]
	if open.Labels["method"] != "Echo" {
		t.Fatalf("open labels lost: %v", open.Labels)
	}

	snap := BuildSnapshot(migrated)["legacy-root"]
	if !snap.Opened || snap.Messages != 1 || snap.MessageBytes != 5 || !snap.HalfClosed {
		t.Fatalf("snapshot progression wrong: %#v", snap)
	}
	if !snap.Final.Success() || snap.FinalCause != "remote" || snap.LastSequence != 6 {
		t.Fatalf("snapshot completion wrong: %#v", snap)
	}

	// The migrated stream is valid v2 JSONL and round-trips.
	var buf bytes.Buffer
	if err := EncodeV2(&buf, migrated); err != nil {
		t.Fatal(err)
	}
	back, err := DecodeV2(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fs09NormalizeTimes(back), fs09NormalizeTimes(migrated)) {
		t.Fatalf("v2 round trip changed events:\n got=%#v\nwant=%#v", fs09NormalizeTimes(back), fs09NormalizeTimes(migrated))
	}
}

// fs09NormalizeTimes compares events independent of the time.Location used by
// time.UnixMilli (Local) versus JSON decoding (UTC); instants are identical.
func fs09NormalizeTimes(events []Event) []Event {
	out := make([]Event, len(events))
	for i, e := range events {
		e.At = e.At.UTC()
		out[i] = e
	}
	return out
}

// fs09CountingSink counts deliveries to an inner sink.
type fs09CountingSink struct {
	inner Sink
	calls int
}

func (s *fs09CountingSink) AppendMigrated(e Event) error {
	s.calls++
	return s.inner.AppendMigrated(e)
}

func TestFS09MigrationPreservesUnknownStatusAndSourceLabels(t *testing.T) {
	src := `{"call":"c1","seq":1,"unix_ms":1,"type":"open","tags":{"source":"legacy-gw","method":"Echo"}}
{"call":"c1","seq":2,"unix_ms":2,"type":"trailer","bytes":9,"tags":{"x-trace":"abc","source":"trailer-gw"}}
{"call":"c1","seq":3,"unix_ms":3,"type":"final","code":"WEIRD_CODE","text":"mystery","tags":{"cause":"unknown","source":"final-gw"}}
{"call":"c2","seq":1,"unix_ms":4,"type":"final","code":"42","text":"numeric"}
{"call":"c3","seq":1,"unix_ms":5,"type":"future-kind","tags":{"kept":"yes"}}
{"call":"c4","seq":1,"unix_ms":6,"type":"open"}
{"call":"c4","seq":2,"unix_ms":7,"type":"trailer","bytes":3}
`
	events, err := MigrateV1JSONL(strings.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}

	c1 := fs09EventsByCall(events, "c1")
	if len(c1) != 2 { // open + merged final
		t.Fatalf("c1 events=%+v", c1)
	}
	var final *Event
	for i := range c1 {
		if c1[i].Kind == KindFinal {
			final = &c1[i]
		}
	}
	if final == nil {
		t.Fatal("c1 has no merged final")
	}
	if final.Status.Code != protocol.CodeUnknown {
		t.Fatalf("unknown code mapped to %v", final.Status.Code)
	}
	if final.Status.Details[LegacyCodeDetail] != "WEIRD_CODE" {
		t.Fatalf("raw code not preserved: %#v", final.Status.Details)
	}
	if final.Status.Message != "mystery" {
		t.Fatalf("message lost: %q", final.Status.Message)
	}
	if final.Labels["cause"] != "unknown" || final.Labels["x-trace"] != "abc" {
		t.Fatalf("trailer/final tags not merged: %v", final.Labels)
	}
	if final.Labels["source"] != "final-gw" {
		t.Fatalf("final source label should be authoritative: %v", final.Labels)
	}
	if c1[0].Labels["source"] != "legacy-gw" || c1[0].Labels["method"] != "Echo" {
		t.Fatalf("open source labels lost: %v", c1[0].Labels)
	}
	if final.Bytes != 9 {
		t.Fatalf("trailer bytes not absorbed: %d", final.Bytes)
	}

	c2 := fs09EventsByCall(events, "c2")
	if len(c2) != 1 || c2[0].Status.Code != protocol.Code(42) {
		t.Fatalf("numeric code not preserved: %+v", c2)
	}
	if c2[0].Status.Details[LegacyCodeDetail] != "42" {
		t.Fatalf("numeric raw code missing: %#v", c2[0].Status.Details)
	}

	c3 := fs09EventsByCall(events, "c3")
	if len(c3) != 1 || c3[0].Kind != Kind("future-kind") || c3[0].Labels["kept"] != "yes" {
		t.Fatalf("unknown kind/label lost: %+v", c3)
	}

	// A trailer with no final is an unknown completion state and is retained.
	c4 := fs09EventsByCall(events, "c4")
	if len(c4) != 2 || c4[1].Kind != KindTrailer || c4[1].Bytes != 3 {
		t.Fatalf("orphan trailer not preserved: %+v", c4)
	}
	snap := BuildSnapshot(events)["c4"]
	if snap.Opened != true || !snap.Final.IsZero() {
		t.Fatalf("orphan call snapshot must stay open/unknown: %#v", snap)
	}

	// The raw unknown spelling survives v2 JSON encoding.
	var buf bytes.Buffer
	if err := EncodeV2(&buf, events); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "WEIRD_CODE") {
		t.Fatalf("unknown code absent from v2 JSON:\n%s", buf.String())
	}
}

// ---------------------------------------------------------------------------
// Recovery: failure mid-stream, resume from watermark, idempotent rerun
// ---------------------------------------------------------------------------

var fs09ErrInjectedFault = errors.New("fs09 injected failure")

// fs09FailingHook fails the Nth BeforeEmit call.
type fs09FailingHook struct {
	mu       sync.Mutex
	calls    int
	failAt   int
	failOnce bool
}

func (h *fs09FailingHook) hook(event Event, line int) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	if h.calls == h.failAt || (h.failOnce && h.calls >= h.failAt) {
		return fs09ErrInjectedFault
	}
	return nil
}

type fs09FailingSink struct {
	inner  Sink
	failAt int
	n      int
	err    error
}

func (s *fs09FailingSink) AppendMigrated(event Event) error {
	s.n++
	if s.n == s.failAt {
		return s.err
	}
	return s.inner.AppendMigrated(event)
}

// fs09OneShotReference migrates the full stream into a fresh slice sink.
func fs09OneShotReference(t *testing.T, data []byte) []Event {
	t.Helper()
	want, err := MigrateV1JSONL(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("reference migration: %v", err)
	}
	return want
}

func TestFS09MigrationResumesFromMemoryWatermark(t *testing.T) {
	data := fs09InterleavedV1()
	log := NewLog()
	store := NewMemoryCheckpoint()
	hook := &fs09FailingHook{failAt: 3}

	// First run fails while emitting the third event (old-a seq2 message).
	_, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), store, WithHooks(Hooks{BeforeEmit: hook.hook})).Run(context.Background())
	if !errors.Is(err, fs09ErrInjectedFault) {
		t.Fatalf("run1 err=%v want injected fault", err)
	}
	cp, err := store.LoadCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if cp.Done || cp.Line != 2 {
		t.Fatalf("watermark after failure=%+v want Line=2 Done=false", cp)
	}
	if len(log.Events("")) != 2 {
		t.Fatalf("log should hold only the two committed events, got %d", len(log.Events("")))
	}

	// Resume with the same source bytes, same destination log and same
	// watermark, fault removed.
	report, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), store).Run(context.Background())
	if err != nil {
		t.Fatalf("resume run: %v", err)
	}
	if !report.Done || report.Records != 10 || report.Emitted != 8 {
		t.Fatalf("resume report=%+v", report)
	}

	got := log.Events("")
	want := fs09OneShotReference(t, data)
	if len(got) != len(want) {
		t.Fatalf("resumed log has %d events, one-shot has %d", len(got), len(want))
	}
	if !reflect.DeepEqual(BuildSnapshot(got), BuildSnapshot(want)) {
		t.Fatalf("resumed snapshot != full replay\n got=%#v\nwant=%#v", BuildSnapshot(got), BuildSnapshot(want))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resumed event stream != one-shot stream\n got=%#v\nwant=%#v", got, want)
	}

	for _, call := range []protocol.CallID{"old-a", "old-b"} {
		callEvents := log.Events(call)
		if fs09CountKind(callEvents, KindFinal) != 1 {
			t.Fatalf("%s must have exactly one final, got %+v", call, callEvents)
		}
	}
	aFinal := fs09EventsByCall(got, "old-a")
	var af *Event
	for i := range aFinal {
		if aFinal[i].Kind == KindFinal {
			af = &aFinal[i]
		}
	}
	if af == nil || af.Sequence != 4 || af.Labels["x-trace"] != "trailer-a" || af.Bytes != 7 {
		t.Fatalf("old-a merged final wrong: %+v", af)
	}
	bFinal := fs09EventsByCall(got, "old-b")
	var bf *Event
	for i := range bFinal {
		if bFinal[i].Kind == KindFinal {
			bf = &bFinal[i]
		}
	}
	if bf == nil || bf.Status.Code != protocol.CodeUnknown || bf.Status.Details[LegacyCodeDetail] != "WEIRD_CODE" {
		t.Fatalf("old-b unknown status lost on resume: %+v", bf)
	}

	// A third run against the completed watermark is a no-op: the sink is
	// never touched and the log keeps exactly the same events.
	before := len(log.Events(""))
	counter := &fs09CountingSink{inner: NewLogSink(log)}
	again, err := NewMigrator(bytes.NewReader(data), counter, store).Run(context.Background())
	if err != nil {
		t.Fatalf("third run: %v", err)
	}
	if !again.Done {
		t.Fatalf("completed run report not done: %+v", again)
	}
	if counter.calls != 0 {
		t.Fatalf("completed run delivered %d events to the sink", counter.calls)
	}
	if len(log.Events("")) != before {
		t.Fatalf("no-op rerun appended events: before=%d after=%d", before, len(log.Events("")))
	}
}

func TestFS09MigrationRerunWithoutCheckpointStillHasOneFinal(t *testing.T) {
	data := fs09InterleavedV1()
	log := NewLog()
	if _, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), NewMemoryCheckpoint()).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	firstCount := len(log.Events(""))

	// Simulate losing the checkpoint but re-running against the same durable
	// destination: Log's sequence/final guards make delivery idempotent.
	report, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), NewMemoryCheckpoint()).Run(context.Background())
	if err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if report.Emitted != 0 || report.Duplicates != uint64(firstCount) {
		t.Fatalf("rerun report=%+v want Emitted=0 Duplicates=%d", report, firstCount)
	}
	if len(log.Events("")) != firstCount {
		t.Fatalf("rerun changed event count %d -> %d", firstCount, len(log.Events("")))
	}
	for _, call := range log.Calls() {
		if fs09CountKind(log.Events(call), KindFinal) != 1 {
			t.Fatalf("call %s has more than one final after rerun", call)
		}
	}
}

func TestFS09FileCheckpointResumeAfterSinkFailure(t *testing.T) {
	dir := t.TempDir()
	cpPath := filepath.Join(dir, "watermark.json")
	data := fs09InterleavedV1()
	log := NewLog()
	cp := NewFileCheckpoint(cpPath)

	sink := &fs09FailingSink{inner: NewLogSink(log), failAt: 4, err: fs09ErrInjectedFault}
	_, err := NewMigrator(bytes.NewReader(data), sink, cp).Run(context.Background())
	if !errors.Is(err, fs09ErrInjectedFault) {
		t.Fatalf("run1 err=%v", err)
	}
	watermark, err := os.ReadFile(cpPath)
	if err != nil {
		t.Fatalf("checkpoint file not written: %v", err)
	}
	if !strings.Contains(string(watermark), `"format": 1`) {
		t.Fatalf("checkpoint content unexpected:\n%s", watermark)
	}
	loaded, err := cp.LoadCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Done || loaded.Line >= 10 {
		t.Fatalf("watermark should be mid-stream: %+v", loaded)
	}

	// Resume with a fresh checkpoint handle (as a new process would) and a
	// healthy sink; the same Log retains already applied events.
	resumed := NewFileCheckpoint(cpPath)
	report, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), resumed).Run(context.Background())
	if err != nil {
		t.Fatalf("file-checkpoint resume: %v", err)
	}
	if !report.Done {
		t.Fatalf("resume report not done: %+v", report)
	}
	want := fs09OneShotReference(t, data)
	if !reflect.DeepEqual(BuildSnapshot(log.Events("")), BuildSnapshot(want)) {
		t.Fatalf("file-resume snapshot mismatch")
	}
	finalCP, err := NewFileCheckpoint(cpPath).LoadCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if !finalCP.Done || len(finalCP.Calls) != 2 {
		t.Fatalf("final checkpoint=%+v", finalCP)
	}
}

func TestFS09MigrationCanceledContextStopsAtBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := NewMigrator(bytes.NewReader(fs09InterleavedV1()), NewSliceSink(), NewMemoryCheckpoint()).Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
}

// ---------------------------------------------------------------------------
// Interleaving with live v2 events
// ---------------------------------------------------------------------------

func TestFS09SnapshotStableWhenLiveV2InterleavesBackfill(t *testing.T) {
	data := []byte(`{"call":"old-root","seq":1,"unix_ms":1700000000000,"type":"open","tags":{"method":"Echo"}}
{"call":"old-root","seq":2,"unix_ms":1700000000100,"type":"header","bytes":24}
{"call":"old-root","seq":3,"unix_ms":1700000000200,"type":"message","bytes":5}
{"call":"old-root","seq":4,"unix_ms":1700000000300,"type":"half-close"}
{"call":"old-root","seq":5,"unix_ms":1700000000400,"type":"trailer","bytes":18,"tags":{"x-trailer":"yes"}}
{"call":"old-root","seq":6,"unix_ms":1700000000500,"type":"final","code":"OK","tags":{"cause":"remote"}}
`)
	log := NewLog()
	store := NewMemoryCheckpoint()
	var live []Event
	var liveMu sync.Mutex

	injectLive := func() {
		next := []Event{
			{Version: 2, Call: "live-a", Sequence: 1, Kind: KindOpen, Labels: map[string]string{"traffic": "live"}},
			{Version: 2, Call: "live-a", Sequence: 2, Kind: KindMessage, Bytes: 2, Labels: map[string]string{"traffic": "live"}},
			{Version: 2, Call: "live-a", Sequence: 3, Kind: KindFinal, Status: protocol.OK(), Labels: map[string]string{"traffic": "live", "cause": "remote"}},
			{Version: 2, Call: "live-b", Sequence: 1, Kind: KindOpen, Labels: map[string]string{"traffic": "live"}},
			{Version: 2, Call: "live-b", Sequence: 2, Kind: KindFinal, Status: protocol.ErrorStatus(protocol.CodeCanceled, "stop"), Labels: map[string]string{"traffic": "live"}},
		}
		for _, e := range next {
			if !log.Append(e) {
				t.Errorf("live event rejected by log: %+v", e)
			}
			liveMu.Lock()
			live = append(live, e.Clone())
			liveMu.Unlock()
		}
	}

	hook := Hooks{BeforeEmit: func(event Event, line int) error {
		// Interleave new v2 traffic exactly between the old message and the
		// absorbed trailer/final completion.
		if event.Call == "old-root" && event.Kind == KindMessage && event.Sequence == 3 {
			injectLive()
		}
		return nil
	}}
	if _, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), store, WithHooks(hook)).Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A further live event arrives after migration completed.
	post := Event{Version: 2, Call: "live-c", Sequence: 1, Kind: KindFinal, Status: protocol.OK(), Labels: map[string]string{"traffic": "live"}}
	if !log.Append(post) {
		t.Fatal("post-migration live final rejected")
	}
	live = append(live, post.Clone())

	migrated, err := MigrateV1JSONL(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	oracle := append(append([]Event{}, migrated...), live...)

	got := BuildSnapshot(log.Events(""))
	want := BuildSnapshot(oracle)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("interleaved snapshot != complete replay\n got=%#v\nwant=%#v", got, want)
	}
	if fs09CountKind(log.Events("old-root"), KindFinal) != 1 {
		t.Fatal("old-root must have exactly one migrated final")
	}
	if snap := got["live-b"]; snap.Final.Code != protocol.CodeCanceled {
		t.Fatalf("live-b snapshot=%#v", snap)
	}
}

func TestFS09MigrationConcurrentWithLiveProducers(t *testing.T) {
	data := fs09InterleavedV1()
	log := NewLog()
	var watched []Event
	var watchMu sync.Mutex
	unsubscribe := log.Watch(func(e Event) {
		if e.Labels["traffic"] == "live" {
			watchMu.Lock()
			watched = append(watched, e.Clone())
			watchMu.Unlock()
		}
	})
	defer unsubscribe()

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			call := protocol.CallID(fmt.Sprintf("live-%d", i))
			base := map[string]string{"traffic": "live"}
			log.Append(Event{Version: 2, Call: call, Sequence: 1, Kind: KindOpen, Labels: base})
			log.Append(Event{Version: 2, Call: call, Sequence: 2, Kind: KindMessage, Bytes: int(i) + 1, Labels: base})
			status := protocol.OK()
			if i%2 == 1 {
				status = protocol.ErrorStatus(protocol.CodeUnavailable, "flaky")
			}
			log.Append(Event{Version: 2, Call: call, Sequence: 3, Kind: KindFinal, Status: status, Labels: base})
		}(i)
	}

	if _, err := NewMigrator(bytes.NewReader(data), NewLogSink(log), NewMemoryCheckpoint()).Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	migrated, err := MigrateV1JSONL(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	watchMu.Lock()
	live := append([]Event(nil), watched...)
	watchMu.Unlock()
	oracle := append(append([]Event{}, migrated...), live...)

	if !reflect.DeepEqual(BuildSnapshot(log.Events("")), BuildSnapshot(oracle)) {
		t.Fatalf("concurrent interleaving snapshot != full replay")
	}
	for _, call := range log.Calls() {
		if fs09CountKind(log.Events(call), KindFinal) != 1 {
			t.Fatalf("call %s final count != 1", call)
		}
	}
}

// ---------------------------------------------------------------------------
// File-to-file streaming path
// ---------------------------------------------------------------------------

func TestFS09MigratorFileToJSONLAndSnapshot(t *testing.T) {
	raw, err := os.ReadFile("../testdata/v1-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	out := &bytes.Buffer{}
	report, err := MigrateV1ToV2Writer(bytes.NewReader(raw), out)
	if err != nil {
		t.Fatal(err)
	}
	if report.Emitted != 5 || report.Records != 6 {
		t.Fatalf("report=%+v", report)
	}
	decoded, err := DecodeV2(out)
	if err != nil {
		t.Fatalf("output is not valid v2 JSONL: %v\n%s", err, out.String())
	}
	if len(decoded) != 5 {
		t.Fatalf("decoded %d events", len(decoded))
	}
	snap := BuildSnapshot(decoded)["legacy-root"]
	if snap.Final.Code != protocol.CodeOK || snap.FinalCause != "remote" || snap.LastSequence != 6 {
		t.Fatalf("file migration snapshot=%#v", snap)
	}
}

func TestFS09DedupSinkSuppressesRepeatedIdentity(t *testing.T) {
	inner := NewSliceSink()
	dedup := NewDedupSink(inner)
	e := Event{Version: 2, Call: "c", Sequence: 1, Kind: KindFinal, Status: protocol.OK()}
	if err := dedup.AppendMigrated(e); err != nil {
		t.Fatal(err)
	}
	if err := dedup.AppendMigrated(e); !errors.Is(err, ErrAlreadyApplied) {
		t.Fatalf("second delivery err=%v want ErrAlreadyApplied", err)
	}
	if len(inner.Events()) != 1 {
		t.Fatal("inner sink should see exactly one event")
	}
}

// TestFS09ResumeRestoresPendingTrailer is the hardest recovery case: the
// watermark is committed after the v1 trailer (seq 5) is held pending its
// final, and the process fails while emitting the merged final (seq 6). The
// pending trailer must survive the JSON checkpoint round trip and be merged
// after resume, producing the identical single completion fact as a full
// one-shot migration.
func TestFS09ResumeRestoresPendingTrailer(t *testing.T) {
	raw, err := os.ReadFile("../testdata/v1-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cpPath := filepath.Join(dir, "watermark.json")
	log := NewLog()
	store := NewFileCheckpoint(cpPath)

	// The fifth BeforeEmit call is the merged seq-6 final (the four earlier
	// records emit directly; the seq-5 trailer emits nothing while held).
	hook := &fs09FailingHook{failAt: 5}
	_, err = NewMigrator(bytes.NewReader(raw), NewLogSink(log), store, WithHooks(Hooks{BeforeEmit: hook.hook})).Run(context.Background())
	if !errors.Is(err, fs09ErrInjectedFault) {
		t.Fatalf("run1 err=%v want injected fault", err)
	}

	watermark, err := store.LoadCheckpoint()
	if err != nil {
		t.Fatal(err)
	}
	if watermark.Done || watermark.Line != 5 {
		t.Fatalf("watermark=%+v want Line=5 Done=false", watermark)
	}
	progress := watermark.Calls["legacy-root"]
	if progress == nil || progress.Pending == nil {
		t.Fatalf("pending trailer not persisted in watermark: %+v", watermark.Calls)
	}
	if progress.Pending.Kind != KindTrailer || progress.Pending.Sequence != 5 || progress.Pending.Bytes != 18 {
		t.Fatalf("restored pending trailer wrong: %+v", progress.Pending)
	}
	if len(log.Events("")) != 4 {
		t.Fatalf("log should hold the four pre-trailer events, got %d", len(log.Events("")))
	}

	// Resume as a new process: fresh checkpoint handle, same destination log.
	resumedStore := NewFileCheckpoint(cpPath)
	report, err := NewMigrator(bytes.NewReader(raw), NewLogSink(log), resumedStore).Run(context.Background())
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !report.Done || report.Emitted != 5 {
		t.Fatalf("resume report=%+v", report)
	}

	got := log.Events("")
	want := fs09OneShotReference(t, raw)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("pending-trailer resume diverged from full replay\n got=%#v\nwant=%#v", got, want)
	}
	if fs09CountKind(got, KindFinal) != 1 || fs09CountKind(got, KindTrailer) != 0 {
		t.Fatalf("expected exactly one merged final and no trailer: %+v", got)
	}
	final := got[len(got)-1]
	if final.Sequence != 6 || final.Bytes != 18 || final.Labels["cause"] != "remote" || !final.Status.Success() {
		t.Fatalf("merged completion after resume wrong: %+v", final)
	}
	snap := BuildSnapshot(got)["legacy-root"]
	if snap.LastSequence != 6 || snap.FinalCause != "remote" || snap.MessageBytes != 5 {
		t.Fatalf("snapshot after pending resume wrong: %#v", snap)
	}
}
