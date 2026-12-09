# operator — Agent & Contributor Guide

Navigation map for `src/operator`. Repo-wide invariants:
[`.agents/architecture-invariants.md`](../../.agents/architecture-invariants.md).

`operator` connects frontend statements and writes to query, catalog, metasrv,
and datanodes. It owns statement dispatch, DDL task conversion, and region-level
insert/delete routing.

## Module map

| Area | Path | Entry point |
| --- | --- | --- |
| Statements | `src/operator/src/statement.rs`, `src/operator/src/statement/` | `StatementExecutor` and per-statement handlers |
| Inserts | `src/operator/src/insert.rs`, `src/operator/src/bulk_insert.rs` | Insert, auto-create/alter, routing, dispatch |
| Deletes | `src/operator/src/delete.rs` | Delete conversion and dispatch |
| Write dispatch | `src/operator/src/write_dispatcher.rs` | Shared insert/delete/bulk dispatch, bounded retries, route refresh and write request rebuilding |
| Request conversion | `src/operator/src/req_convert.rs`, `src/operator/src/req_convert/` | Table/row/column requests to region requests |
| Region requests | `src/operator/src/region_req_factory.rs` | Region-level DDL/DML request construction |
| Procedures | `src/operator/src/procedure.rs` | Metasrv procedure administration |
| Flow | `src/operator/src/flow.rs`, `src/operator/src/statement/ddl.rs` | Flow requests and internal mode selection |
| Write queue foundation | `src/operator/src/write_queue.rs`, `src/operator/src/write_queue/` | Memory budget and charge guards, queue lifecycle, settlement evidence, retry records and retained request ownership |

## Write queue foundation

`src/operator/src/write_queue.rs` declares `ledger`, `state`, `settlement`,
`record`, `completion` and `admission`. The dependency direction is one-way:
`record` depends on `ledger` and on the `write_request` helpers that describe a
prepared request; `completion` depends on `ledger` and `settlement`;
`admission` depends on `record`, `completion`, `ledger`, `state` and
`settlement`. `write_queue` does not depend on `write_dispatcher`; request
facts shared by the queue and the dispatcher live in `write_request`. Lower
layers must not depend on higher ones. This layer
provides no queue store, replay runtime, worker, transport submission or
frontend wiring, and the queue is not operational. Admission acceptance
reserves budget charges and publishes a completion observer; it is not queue
insertion, FIFO ordering or replay authorization. The conservative memory
accounting model (what is included and excluded, and why it estimates rather
than measures RSS) is documented once in `src/operator/src/write_queue.rs`;
type docs describe only their own invariant and ownership.

Tests live in the module that owns the behavior (`ledger.rs`, `state.rs`,
`settlement.rs`, `record.rs`, `completion.rs`, `admission.rs`). Only lifecycle
tests that genuinely span layers belong in
`src/operator/src/write_queue/tests.rs`; they exercise admission, budget,
record and completion together, including shared-charge lifetime with retained
request handles.

The budget and the other write-queue internal locks (`Admission`,
`CompletionEntry`) use `parking_lot::Mutex` rather than `std::sync::Mutex`.
Internal locks participate in retained-memory accounting, and
`std::sync::Mutex` has Darwin/macOS lazy-allocation behavior that can
invalidate the intended estimate. `parking_lot::Mutex` avoids that lazy
allocation and the poisoning paths, keeping the account consistent across
platforms and letting an unwind release the locks. This is a cross-platform
accounting-correctness choice, not style, and the estimate is still not an
exact measure of allocator consumption. The queue does not mix both mutex
types.

## Change coupling

- New statement kinds usually touch parser/AST handling, frontend permission
  and interception, executor dispatch, and sqlness cases.
- DDL task changes require matching `common-meta`, metasrv, recovery, and
  compatibility updates.
- Insert/delete conversion changes must cover both request formats, partition
  routing, and schema-on-write behavior.
- Flow creation changes must stay aligned with `src/flow/AGENTS.md` and
  `common-meta` flow metadata.

## Testing

```bash
cargo nextest run -p operator
cargo sqlness bare -t <case>
```

Check standalone and distributed routing when changing region dispatch.
Write retries operate on prepared region requests in `write_dispatcher`; keep
admission and Flow side effects outside retries, and preserve successful regions.
Process-local write attribution must follow the same row masks through batching
and retry repartitioning; only confirmed storage responses advance progress.

Write admission uses fallible `write_meter!` calls in `Inserter::do_request`
and `handle_bulk_insert`, before flow side effects and datanode dispatch. Bulk
records carry row counts and the request channel with zero WCU. Validate both
the default `meter-macros/noop` build and active metering when changing this path.
Finite requests split internally use `admit_write` / `admit_row_insert_batches`
before dispatch. Their database-scoped `QueryContext` admission prevents a second
row debit while `do_request` still records WCU for the actual writes.
Async table-batcher outputs carry storage completions in `OutputMeta`; keep
them when combining submissions so callers can distinguish admission from success.
