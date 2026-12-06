# FrameScope

FrameScope is a small Go middleware kernel for streaming RPC semantics. It owns
call ancestry, header/trailer metadata, half-close, deadline inheritance,
cancellation propagation, final-status arbitration and proxy fan-out receipts.
It deliberately assumes that frames are already delivered reliably.

The packages are usable independently, while `cmd/framescope-demo` exercises
four end-to-end flows with in-memory streams. The implementation has no
external dependencies.

```sh
go test ./...
go run ./cmd/framescope-demo
```

The observable contract is:

* response headers are sealed before the first response or final status;
* trailers become visible atomically with the one final status;
* half-closing one direction leaves the opposite direction usable;
* a child deadline never exceeds its parent and cancellation reaches active
  descendants;
* queued messages are delivered in order before `Recv` reports the final
  status;
* fan-out results retain successful values, metadata provenance and failure
  receipts independently.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.

## v1 → v2 event migration

The committed v1 log writes a call's `trailer` and `final` as two separate
records (`testdata/v1-events.jsonl`, sequences 5 and 6). `observe` provides a
recoverable streaming migration that turns that split pair into the single v2
completion fact:

* `observe.MigrateV1JSONL` / `observe.MigrateV1Events` are the pure
  complete-replay transform: the trailer's tags and byte count are absorbed
  into the merged `KindFinal` (which keeps the final record's per-call
  sequence), the standalone paired trailer disappears, and every other event
  keeps its call, parent, sequence, timestamp, kind, labels and bytes.
* Unknown v1 status spellings are preserved: known codes map to
  `protocol.Code`, numeric codes map to their value, and anything else becomes
  `protocol.CodeUnknown` with the original text in
  `Status.Details["framescope.io/legacy-code"]`. Unknown event kinds and all
  `tags` (including source/provenance labels) are retained verbatim. A trailer
  with no following final is kept as `KindTrailer` so the call's unknown
  completion state is not synthesized away.
* `observe.Migrator` streams line by line and commits a `Checkpoint` watermark
  (`observe.CheckpointStore`; `MemoryCheckpoint` and atomic `FileCheckpoint`
  included) after each line. Re-running resumes by skipping the watermarked
  lines; a failed line never advances the watermark. Delivery goes through the
  `Sink` interface (`LogSink`, `JSONLSink`, `SliceSink`, `DedupSink`).
* Repeated execution cannot create a second final: migrated events carry their
  original per-call sequences and `Log` rejects stale/duplicate sequences and
  post-final appends (`LogSink` maps that to `observe.ErrAlreadyApplied`); a
  completed checkpoint makes `Run` a no-op.
* Snapshot equivalence under interleaving follows from the sequence-preserving
  transform and `BuildSnapshot`'s `(call, sequence)` ordering: migrating old
  backfill while live v2 events are appended to the same `Log` yields the same
  snapshot as replaying the whole history. `TestSnapshotStableWhenLiveV2InterleavesBackfill`
  and `TestMigrationConcurrentWithLiveProducers` pin this.

The command-line wrapper runs the file-to-file migration with checkpoint and
output dedup:

```sh
go run ./cmd/framescope-migrate \
  -source testdata/v1-events.jsonl \
  -output /tmp/v2-events.jsonl \
  -checkpoint /tmp/migration-checkpoint.json
```

The v2 JSONL is written to `-output` (or stdout when `-output` is empty); a
JSON summary containing the `Report` and `BuildSnapshot` result is printed to
stderr.
