# RUST-OPT-01: incremental replication and batch ACK v2

## Scope and diagnosis

Baseline: `2f0876a3d1c994d95d4394ca27529eae4ff6bf92`, branch
`feature/rust-sync-v3` (the existing remote branch uses lowercase `rust`).
Reported VPS measurements: 100 changes / 35.887 s; 500 / 166.022 s.
Those measurements do not include stage profiling and cannot establish the
percentage attributable to each SQL operation.

Code inspection identifies three sources of latency amplification:

* One remote `CALL crm_sync_ack_v1` per revision, plus diagnostic reads on rejection.
* One remote dirty lookup per referenced parent, including repeated IDs.
* Per-row target preimage, applied-revision lookup and local ACK-resolution UPDATE.

This change batches those operations. It does **not** remove the four complete
referential anti-joins, change the CDC triggers, or change Python/Laravel/VPS files.
Business mutations remain in dependency order with their original per-row audit
and report queue writes in the destination transaction. Grouped business UPSERTs
would reduce local round trips further, but require handling heterogeneous projected
values, packet limits and indirect-delete audit preimages. They are deferred until
the stage measurements justify that extra change. No report execution is enabled.

## Metrics

Each CDC execution emits `CDC stage metrics` and persists the measured stages in
`crm_sync_runs.detalles_json.stages`; successful callers also receive `summary.stages`.
Stages: `dirty_read`, `records_dependencies`, `hash_compare`, `target_write`,
`audit` (including report enqueue), `referential_validation`, `commit`,
`remote_ack`, `local_ack_resolution`. Additional source snapshot/control stages
account for transaction setup and run administration.

Each stage reports `elapsed_us`, `queries`, `calls`. Query counts are SQL commands
submitted by the instrumented client, including failed attempts, **not** the
internal SQL statements of the procedure, driver connection pings, prepare packets
or TCP packets. Wall-clock duration is independent of the sum of stages and includes
pool waits and finalization. No IDs, row contents or credentials are metric labels.
The metrics scope is per Tokio task/run and records controlled error exits too.
An abrupt process termination cannot flush in-memory metrics.

## Bounds and recovery

CDC transport pages are capped at 500 seed revisions (smaller requested batches,
including 1, remain valid). Source projections and parent dirty lookups use
deduplicated sets of at most 200 IDs per SQL command inside the same consistent
snapshot. Destination preimages use the same bound; applied-revision reads and ACKs
use at most 500 identities. Expansion is limited by the pilot's four references
per assignment; no full dependency list is loaded on parent deletion.

A destination COMMIT remains the prerequisite for every ACK. Both normal processing
and recovery use the same v2 path. A response must contain exactly one valid result
for every requested identity, including version, ordinal, epoch, table, row ID and
revision. Missing, duplicated, malformed or mismatched results reject the whole
local resolution. The remote transaction may already have committed: local revisions
remain pending and recovery will receive `already_absent` for consumed keys.

Local resolution is a single MySQL 8 UPDATE JOIN JSON_TABLE per response. It changes
only unresolved ACK fields; action, original applied run/time, business audits and
report tasks remain immutable on replay. An ACK/network failure closes the current
run with its original error, avoiding repeated processing of the same dirty page.
Recovery drains bounded pages within the run budget. The budget is checked between
atomic batches, never by interrupting an in-progress destination COMMIT.

## Additive integration contract for the Laravel agent

Deliverable SQL: [`crm_sync_ack_batch_v2.sql`](../sql/contracts/crm_sync_ack_batch_v2.sql).
This is a proposed migration body; Rust does not install it. The Laravel agent must
wrap it in an **additive, explicit migration**, select the authorized schema and
retain `crm_sync_ack_v1` for existing clients. Install v2 before switching consumers;
the new binary deliberately fails closed if v2 is absent. No automatic v1 fallback.

Call from an autocommit connection, outside another transaction:

```sql
CALL crm_sync_ack_batch_v2(:epoch, :items_json);
```

`epoch` is the exact 36-character source epoch. `items_json` is an array of 1..500
objects, at most 128 KiB. Each object contains `tabla` (one of the three pilot tables),
`fila_id` (canonical positive unsigned BIGINT decimal **string**), `revision`
(exact 36-character revision). Strings preserve identity above JavaScript's 2^53
integer boundary. Duplicate (table,row,revision) requests are rejected atomically.
Multiple already-persisted revisions of the same row can appear in recovery.
Validate text before SQL casts; never truncate identifiers. The table allowlist must
be deliberately extended with the future 16-table contract, not inferred from input.

Returned row set, sent only after the source transaction COMMIT:

| Field | Meaning |
| --- | --- |
| contract_version | integer 2 |
| idx | 1-based ordinal in request |
| epoch, tabla, fila_id, revision | exact request identity; fila_id is text |
| status | confirmed / superseded / already_absent / pending_epoch_check |
| current_revision | matching revision for confirmed, observed different revision for superseded, NULL otherwise |

The procedure uses READ COMMITTED, holds a shared lock on the state row until COMMIT
and locks current dirty keys in table/row/revision order. Business snapshot reads
continue to use REPEATABLE READ. Epoch/inactive mismatch deletes nothing. An exact matching row
is deleted by the **procedure**, never by the consumer. A different current revision
is retained and reported as superseded. Missing keys are already_absent. SQL errors
roll back the entire source transaction. The consumer retries server errors 1020
(concurrently replaced record), 1205 (lock wait) and 1213 (deadlock) at most three
calls with 25/50 ms backoff; each attempt is counted. Other errors and ambiguous
network loss close the run and leave persistent recovery for the next execution.
This is not a distributed transaction: lost replies remain ambiguous and are resolved
by exact idempotent retry. Temporary state is connection-local and bounded to 500.

Permissions for the deployment owner:

* CREATE ROUTINE (and ALTER ROUTINE for controlled rollback) in the selected schema.
* A dedicated, non-root definer with SELECT on crm_sync_state, SELECT/DELETE on
  crm_sync_dirty and CREATE TEMPORARY TABLES in that schema. No global grants.
* Consumer: existing SELECT grants on CDC/projection tables; add
  `GRANT EXECUTE ON PROCEDURE authorized_schema.crm_sync_ack_batch_v2 TO consumer`.
  Keep the v1 EXECUTE grant while old clients exist. No consumer DELETE on dirty.
* Bind the definer explicitly in the Laravel migration to an authorized account;
  the portable SQL fixture uses the installing account only in disposable CI.

MariaDB JSON_TABLE is available since 10.6; CI is pinned to 11.8.9, the requested
source version. References: [JSON_TABLE](https://mariadb.com/docs/server/reference/sql-functions/special-functions/json-functions/json_table)
and [transactional FOR UPDATE](https://mariadb.com/docs/server/reference/sql-statements/data-manipulation/selecting-data/for-update).

## Reproducible benchmark

`bash scripts/benchmark_opt01.sh` requires initialized **disposable local Docker**
fixtures and Git history containing the baseline commit. The script never connects
to Hostinger or a VPS. It uses the same `tests/opt_benchmark.rs` harness for baseline
and optimized release code, separate from normal functional tests.

Matrix: 100, 500, 1000, 10000 inserts into clientes_cuentas, plus 100 and 500
updates to asignar_clientes with all four references populated; batch-size=500; reports
queued but disabled; Toxiproxy with 0 or 20 ms downstream latency and zero jitter.
The measured SELECT probe reports actual delay observed through the proxy. This is
real TCP delay, not a sleep substituted for a SQL operation. Each sample runs the
full engine and asserts row counts, resolved revisions, audit/report counts and
preserved leading zeros. Fixture seeding and verification are outside the timer.
The assignment workload establishes identical rows first, then changes `name`,
exercising hash comparison, shared dependencies and nonempty integrity joins.
The baseline and optimized variants use the same schemas and servers. Each matrix
cell is one sample: results are evidence for this workload, not a p95 SLA or a
prediction of VPS behavior. Existing PERF-01 100k-assignment tests retain the
separate large-table validation coverage.

CI uploads raw per-case logs and JSON, including process peak RSS (`VmHWM`, which
also includes fixture/client work and differs from systemd service accounting).
The provided VPS targets (100 <=5 s, 500 <=15 s) still require a separately
authorized VPS benchmark with the actual network, data and resource limits.
No claim of meeting those VPS targets is made from CI measurements.

## Verification

All prior unit/integration/fault tests remain. New tests cover batch exact identity,
supersession, absent rows, epoch rotation/inactive capture, malformed requests,
lost/partial responses, bounded dependency queries, stage query counts and zero
budget. Six additional subprocess tests activate each real interruption point in
controlled-error and abort modes with three revisions in the same committed batch.
They verify persistent data/dirty state, run finalization, original audit identity
and timestamps, ACK resolution, and one report/change per actual operation.

Experimental results are published as `rust-opt-01-benchmark-results` by the
Actions run for each tested commit. Raw measurements and the generated comparison
are the authority; this source document does not predict performance numbers.
