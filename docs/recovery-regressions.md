# CDC regression acceptance

INT-07 uses IF(reference = deleted_id, NULL, reference) independently for each
column. Both SQL mutation and JSON after-image use identical predicates.
INT-08 stores full assignment projections. The unique per-run change record
keeps its original before-image unchanged and replaces its complete after-image
on subsequent direct or indirect edits. JSON null is a stored value, not a
merge/delete instruction. Nonprojected properties remain absent.

The source child dirty revision is never invented or ACKed by propagation.
SQL INSERT SELECT audits effects in bounded Rust memory. The parent report
task and its run identify all these scopes; incremental report consumers must
read both before/after images from crm_sync_cambios for that run. Child NoOp
processing and ACK recovery do not add a report task. updated_at is explicitly
self-assigned during referential effects.

Every controlled CDC exit flows through one async finalizer. Audit or release
failures are logged; an existing primary error is retained, while a finalizer
error becomes the result if processing otherwise succeeded. The lock socket
is detached and closed, never returned to the pool holding an advisory lock.
Abandoned CDC detection requires the same source advisory lock plus a matching
source stored in run details and the 30-minute grace period. Legacy running
rows without source provenance require operator review, not a global update.

REC-01 tests launch the test executable as a subprocess, actually set each
fault point, and test both returned errors and process abort. Recovery checks
original revision action/run/time, row persistence, dirty state, ACK diagnosis,
change count and report count. Lab authorization is task-local after schema
and SHOW GRANTS checks: broad global/production/role grants are rejected.
Fixtures and accounts are disposable Docker-only resources.

## PERF-01

The acceptance test perf01_full_validation_100k_assignments generates 100,000
assignments server-side with three non-null indexed user references. Five
measurements include the full four-relationship validator and target commit,
reported in CI as PERF01 full_validation_commit_ms. This is a synthetic runner
measurement, not a benchmark of the 1-vCPU VPS or its real data distribution.

Full validation performs four anti-joins per committed unit: cost grows with
the assignment population, not only batch size. At batch-size=1 it can dominate
the workload. Keep the full validator until a validated baseline and exclusive
target-writer policy can support incremental validation: check changed child
IDs plus remaining incoming references for deleted parents, with a periodic
full audit. Another option is physical RESTRICT FKs plus explicit propagation;
this requires validating existing data and adapting bootstrap. Neither
optimization is enabled here. Transaction duration and SQL lock/undo volume
for high-fanout deletes remain proportional to fanout even though Rust memory
is bounded. Time budget is cooperative between atomic units, not a promise
that an in-flight commit finishes before the deadline.
