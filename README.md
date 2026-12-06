# FrameScope

FrameScope is a small Go middleware kernel for streaming RPC semantics. It owns
call ancestry, header/trailer metadata, half-close, deadline inheritance,
cancellation propagation, final-status arbitration and proxy fan-out receipts.
It deliberately assumes that frames are already delivered reliably.

The packages are usable independently, while `cmd/framescope-demo` exercises
five end-to-end flows with in-memory streams. The implementation has no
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
* cancellation carries a structured receipt (`protocol.CauseReceipt`) on every
  hop: `Direct` is why that hop ended, `Root`/`Origin` name the upstream root
  cause, and one `ID` is shared by the whole chain. Propagation replaces only
  `Direct` and `Hop`, so a receipt never grows with ancestry depth and never
  carries policy-controlled metadata. The winning final is still the single
  arbiter winner, and that same `ID` appears on the losing final, on failed
  fan-out branches and in `observe` events.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.
