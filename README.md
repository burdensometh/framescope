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
  receipts independently;
* `bridge.Hedger` runs one primary attempt and, after `HedgePolicy.Delay`
  without an acceptable result, exactly one backup attempt. Both share the
  same derived `deadline.Budget`; the backup is only armed while
  `now + MinimumWork <= Budget.StartBy`, so the return-trip reserve is
  preserved. The first acceptable receipt commits (`Receipt.Committed`) and
  the other attempt is canceled; both receipts — including the canceled
  loser or a budget-skipped backup — stay available with explainable
  statuses. The hedge timer and parent/fan-out cancellation arbitrate one
  launch decision under a mutex, so a cancellation that wins the race never
  starts the backup side effect. `Fanout.Hedge` binds the same run to
  `Fanout.Stop`; `HedgedInvoker` adapts the orchestrator to `Invoker` for
  use with `Fanout.Start` and `RetryingInvoker`.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.
