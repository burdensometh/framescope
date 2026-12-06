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

## Resumable streams (`resume`)

The baseline assumes a healthy transport; the `resume` package layers
temporary-disconnect continuation on top of that for long-lived streams. A
logical call (`protocol.CallID`) is established once and survives one or more
connection generations. The transport layer owns reliability here, while the
call's semantic state lives on the `resume.Session`, never on a connection.

* capability is advertised in the `Open` frame (`resume-capable`); a peer
  without it gets an explicit `ErrResumeUnsupported`, and a final result
  already committed stays queryable;
* each direction keeps its own one-based data sequence and resumes from its
  own last confirmed position — the two directions are independent;
* outbound data frames (including the formal header, half-close and the
  terminal frame) are held in an ordered replay buffer until acknowledged,
  then replayed in original order with their original sequences;
* inbound replay duplicates are suppressed by sequence, so a frame already
  delivered to the application never appears twice;
* acknowledgements are cumulative and emitted when a frame is actually handed
  to `Recv`; control frames (`FrameAck`, `FrameResume`) carry watermarks and
  do not consume data sequence numbers;
* a replacement generation strictly out-numbers the prior one, which is then
  fenced: reads and writes on the superseded transport fail with
  `ErrFencedGeneration` and cannot deliver frames or acknowledgements, nor
  poison the new generation;
* resumption inherits the original call `deadline.Budget` verbatim — the
  deadline is never restarted — and refuses once it has elapsed, leaving the
  committed final fact available through `Final`/`Wait`.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.
