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

## Aggregation contracts

`bridge.Aggregate` only knows the three factual mixes (all OK, `PARTIAL`, all
failed). Callers that need a call contract such as "at least two successes and
the designated primary branch must succeed" compose `bridge.Policy` clauses
and evaluate them over the **complete** receipt set:

```go
contract := bridge.AllOf(
    bridge.RequireSuccessCount(2),   // >= 2 successful receipts
    bridge.RequirePrimary("main"),   // the "main" branch must succeed
)
result := bridge.AggregateWith(receipts, contract)
// or, end-to-end with the fan-out (every branch is drained first):
result := fanout.RunAllWithPolicy(requests, contract)
// or the declarative shorthand:
result := fanout.RunContract(requests, 2, "main")
```

Built-in clauses: `RequireSuccessCount`, `RequireSuccessfulBranches`
(distinct branch names), `RequireBranch`/`RequirePrimary`/`MustSucceed`,
`RequireAllSucceeded`; combinators: `AllOf`/`All`/`And`, `AnyOf`/`Any`/`Or`,
`Not`, plus the ready-made `QuorumWithPrimary(quorum, primary)` and the
declarative `bridge.Contract{MinSuccesses, Primary, RequireAll}`. A policy is
a plain `func([]Receipt) bridge.Decision` (or `bridge.Strategy`); each
decision carries a stable name, message, observations and a child tree.

The layering is deliberate:

* `Result.Receipts`, `Result.Values` and the merged header/trailer are always
  complete — success values and failure receipts (including late arrivals,
  duplicates and cancellations) are never dropped or overwritten by a
  verdict.
* `Result.Factual` keeps the raw three-way status (`OK`/`PARTIAL`/failure);
  `Result.Contract` holds the verdict tree.
* When a contract is not met, the outward `Result.Status` is
  `protocol.CodeContractUnmet` — a hard failure, never `CodePartial` — with
  the unmet clauses and every failure reason in `Status.Details`. A met
  contract reports `OK` even when a minority branch failed; the raw partial
  mix stays visible in `Factual`.
* Empty input is deterministically `CodeInvalidArgument` (no vacuous success);
  duplicate `Branch#Attempt` submissions are ordered stably, the canonical
  (highest-attempt/latest) receipt defines the branch clause, and the
  generation-safe inflight map means a superseded duplicate's completion can
  never remove the newer branch's cancellation handle; `Fanout.Stop` and
  context cancellation settle every in-flight branch to a `CANCELED` receipt
  that the contract evaluates like any other failure.

`observe.LegacyV1Encoder` is the authoritative producer of the committed v1
sample in `testdata/v1-events.jsonl`. Benchmarks use slow reference mergers as
correctness oracles.
