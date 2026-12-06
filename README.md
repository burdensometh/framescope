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

Send quota:

* each direction meters its messages independently; `call.Options.Quota`
  bounds how many messages the peer may have accepted but not read;
* credit is returned only when the peer actually reads a message
  (`Recv`), never on notification, and the same message (or a repeated
  notification) returns credit at most once;
* `Send` blocks when no credit is available. Cancellation (`SendContext`),
  timeout (`SendWithTimeout`) or either endpoint's final status ends the wait;
  a rejected or cancelled message never appears in the peer queue;
* half-closing one direction does not affect accepted messages in the other
  direction, and quota is accounted per direction;
* send decisions are recorded per call as `send-blocked`, `send-accepted`,
  `send-rejected` and `quota-released` events carrying a quota snapshot
  (`QuotaLimit`, `Outstanding`, `Quota`) and reason; `call.Call.EventsObserved`
  and `AppendToLog` export them to `observe`, whose snapshot reconstructs the
  outcome.

`quota.Meter` is the standalone credit meter used by `call`; it can be reused
when a transport needs the same per-direction accounting.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.
