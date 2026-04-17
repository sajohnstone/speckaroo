# Research: Databricks MongoDB CDC Ingestion

**Phase**: 0 — Pre-design research  
**Branch**: `001-databricks-mongodb-cdc`  
**Date**: 2026-04-16

---

## R-001 · MongoDB Change Streams (pymongo)

**Decision**: Use pymongo's `collection.watch()` API to open a change stream and read events
in batches by iterating the cursor with a per-batch time limit.

**Rationale**:

- `watch()` returns a `ChangeStream` iterator; each event contains `operationType`
  (`insert` / `update` / `replace` / `delete`), `documentKey._id`, `fullDocument`, and
  `_id` (the resume token).
- Setting `full_document='updateLookup'` returns the complete post-update document state,
  not just the changed fields — required for upsert writes to the target table.
- The resume token (`event['_id']`) is the checkpoint: storing it enables safe restart from
  the exact position in the oplog where the pipeline stopped.
- `start_after=<token>` re-opens the stream from a saved checkpoint on restart.

**Alternatives considered**:

- Kafka + MongoDB Connector: More robust at high scale but adds significant infrastructure
  overhead; out of scope for POC.
- MongoDB Atlas Triggers / EventBridge: Cloud-specific and not portable; out of scope.
- Debezium: Mature CDC tool but requires Kafka; deferred to post-POC if volume demands it.

**Key edge case**: If the oplog window expires while the pipeline is stopped (e.g., after a
long outage), the saved resume token becomes invalid and the stream raises
`OperationFailure`. For the POC, the job fails fast and requires manual intervention
(checkpoint reset + full re-sync). This is documented in the spec edge cases.

---

## R-002 · Checkpoint Management

**Decision**: Store the MongoDB resume token in a dedicated Delta table
(`_checkpoints`) in the target schema. Read at job start; write atomically after each
successful merge batch.

**Rationale**:

- Delta tables are already present in the environment — no extra infrastructure.
- Delta ACID semantics ensure the checkpoint row is consistent with committed data writes:
  if the merge succeeds but the checkpoint write fails, the next run safely re-processes
  the same batch (idempotent by design via the merge key).
- Queryable via SQL for debugging and operational visibility.

**Schema**:

```text
collection_fqn  STRING     -- "<database>.<collection>", partition/lookup key
resume_token    STRING     -- JSON-serialised BSON resume token
updated_at      TIMESTAMP  -- Wall-clock time of last successful write
```

**Alternatives considered**:

- Databricks job tags / metadata: Not durable; not queryable.
- DBFS file: Works but not Unity Catalog managed; harder to control access.
- External KV store (Redis): Unnecessary dependency for POC scale.

---

## R-008 · Delta Lake CDC Write Pattern

**Decision**: Use Delta `MERGE` (upsert) keyed on `_id` for inserts and updates.
For deletes, apply a **soft-delete**: set `_cdc_deleted = true` and `_cdc_deleted_at`
rather than removing the row.

**Rationale**:

- `MERGE` satisfies the idempotency requirement: re-running with the same events produces
  identical results.
- Soft-delete preserves history for analytical use cases and avoids the complexity of
  co-ordinating hard deletes across downstream consumers.
- `replace` operations in MongoDB change streams are treated identically to `update`
  (full document replacement via upsert).

**CDC metadata columns added to target table**:

```text
_cdc_op          STRING    -- 'insert', 'update', 'delete'
_cdc_ts          TIMESTAMP -- MongoDB cluster time of the event
_cdc_ingested_at TIMESTAMP -- Wall-clock time this row was written
_cdc_deleted     BOOLEAN   -- true if document was deleted in source
_cdc_deleted_at  TIMESTAMP -- Deletion timestamp; null if not deleted
```

**Alternatives considered**:

- Append-only (event log): Simpler writes but complicates downstream queries needing current
  state; deferred if audit log use case emerges.
- Full table replace per run: Not viable for incremental CDC; fails idempotency for
  concurrent consumers.

---

## R-010 · DAB Job Parameters and Secrets

**Decision**: All runtime inputs are Databricks job task parameters declared in the bundle
YAML. The MongoDB URI is retrieved at runtime via `dbutils.secrets.get(scope, key)` —
never passed as a plaintext parameter or logged.

**Rationale**:

- Bundle YAML is version-controlled and peer-reviewed; no secrets may appear in it
  (Constitution Principle I).
- Databricks secret scopes are the standard credential store for Databricks workloads and
  support per-environment scopes (`dev-secrets`, `staging-secrets`, `prod-secrets`).
- Passing scope name + key name as parameters (not the secret value itself) keeps the
  interface flexible without exposing credentials.

**Parameter list**: See [contracts/job-parameters.md](contracts/job-parameters.md).

---

## R-012 · Observability Pattern

**Decision**: Write one row to a shared audit Delta table (`_ingestion_audit`) at job
completion (success or failure). Configure a bundle-level email/webhook alert on workflow
failure for the `prod` target. Emit a duration-threshold alert for SLA breach.

**Rationale**:

- Constitution Principle V requires structured logs with `job_run_id`, `task_key`, and
  record counts at entry and exit.
- A Delta table is queryable via SQL for ad-hoc investigation and dashboard queries,
  with no additional tooling required.
- Bundle-level alerting (`email_notifications` in the job YAML) is the simplest DAB-native
  solution that satisfies the "failure alert within 5 minutes" success criterion.

**Alternatives considered**:

- MLflow tracking: Designed for ML experiments; less ergonomic for operational metrics.
- Databricks job metrics API: Limited queryability cross-run.
- External observability (Datadog, Splunk): Valid post-POC; adds dependency now.

---

## R-003 · Cursor Expiry and Error Handling

**Decision**: Configure MongoDB oplog window ≥ 72 hours. Catch `OperationFailed` and
`CursorNotFound` and retry with `resumeAfter(stored_token)`. If the oplog window is
exceeded (token invalid), raise a CRITICAL alert and exit — manual checkpoint reset
and full re-sync required.

**Rationale**: With a 15-minute cron and a 72-hour oplog, there is a 288× safety margin
against token expiry. Catching both error codes handles the edge case where MongoDB labels
`CursorNotFound` as non-resumable yet the cursor can be re-established via a fresh stream
from the stored token.

**Alternatives considered**: `startAtOperationTime` (less precise, requires a known
timestamp); ignoring errors (silent data loss).

---

## R-004 · `resumeAfter` vs `startAfter`

**Decision**: Use `resumeAfter` for all normal restarts. Use `startAfter` only after
receiving an `invalidate` event (collection drop or rename).

**Rationale**: `resumeAfter` resumes the existing stream at the next change after the
stored token. `startAfter` creates a new stream — required after invalidation because the
server has closed the original stream and will reject a `resumeAfter` request past an
invalidate event.

**Implementation**: Store an `invalidated` BOOLEAN flag alongside the resume token in
`_checkpoints`. On job start, if `invalidated = true`, open a fresh stream with no token
(`startAfter`). Clear the flag after the first successful batch.

**Alternatives considered**: Always using `startAfter` (creates a new stream even for
normal restarts — wasteful and semantically different from resume).

---

## R-005 · Insert-Then-Delete Race Handling

**Decision**: Accept that insert-then-delete events processed in the same batch are
handled correctly via the MERGE + soft-delete pattern. No special-casing required.

**Rationale**: The change stream emits both the insert event (with `fullDocument`) and the
delete event. Processing them in `clusterTime` order via the MERGE first upserts the
document, then applies the soft-delete flag — correct net result. For POC volume
(< 10k events / 15 min), this race is low-frequency and the pipeline handles it
transparently.

**Alternatives considered**: Compacted event log with deduplication in Kafka or an outbox
table (adds significant infrastructure complexity beyond POC scope).

---

## R-006 · Collection Drop / Rename (Invalidate Events)

**Decision**: On receiving `operationType: "invalidate"`, set `invalidated = true` in the
`_checkpoints` row for that collection, log a CRITICAL-level alert, and exit the run
gracefully. The next scheduled run reads the flag, opens a fresh stream without a token,
and resumes from the beginning of the new collection's history if the collection has been
recreated.

**Rationale**: MongoDB closes the change stream on collection drop or rename. Attempting
`resumeAfter` past an invalidate event causes a server error. Explicit flagging in the
checkpoint table enables self-recovery without manual intervention when the collection
is recreated, while still alerting the operations team.

**Alternatives considered**: Ignoring invalidate events (stream closes silently; next
batch fails with a hard error and no recovery path).

---

## R-007 · Full Document Strategy

**Decision**: Use `fullDocument: "postImage"` (requires MongoDB 6.0+ with
`changeStreamPreAndPostImages` enabled on each watched collection).

**Rationale**: Post-image is stored atomically at write time, accurately reflecting the
document state at commit. `updateLookup` performs a separate `findOne` per update event,
introducing extra I/O and a race condition if the document changes between the event and
the lookup. For the POC (full document state written on each change, per spec assumption),
post-image is both more accurate and cheaper.

**Fallback**: If MongoDB < 6.0 or post-images not enabled, fall back to `updateLookup`
and log a WARNING. Hard-fail for UPDATE events if neither post-image nor `updateLookup`
returns a full document.

**Alternatives considered**: `updateLookup` (extra I/O, race conditions); delta-only
storage (more complex downstream logic, out of POC scope).

---

## R-009 · DAB Structure and Task Type

**Decision**: Use a `python_wheel_task` (not a notebook task). Source code packaged as
a Python wheel under `src/cdc_pipeline/`. Bundle root at `databricks.yml`; job definition
in `resources/jobs/mongodb_cdc_ingestion.yml`.

**Rationale**: Wheel tasks are testable (pytest, no live cluster needed for unit tests),
versioned (build artifact), and reproducible across clusters without environment drift.
Constitution Development Workflow prohibits exploratory/scratch notebook code in
production tasks; notebooks are reserved for ad-hoc analysis.

**Cron expression**: Quartz format `0 */15 * * * ?` (every 15 minutes UTC). Pause status
is parameterised per target (`PAUSED` for dev/staging, `RUNNING` for prod).

**Alternatives considered**: Notebook task (rejected per constitution); Databricks
Workflows DLT pipeline (continuous streaming — out of POC scope); Airflow-triggered Python
(extra orchestration dependency).

---

## R-011 · Storage for Checkpoints and Audit Log

**Decision**: Two dedicated Delta tables in the target schema:

- `_checkpoints`: one row per `collection_fqn`; resume token JSON + `invalidated` flag.
- `_ingestion_audit`: append-only; one row per run at job exit (success or failure).

Both tables are created by the job if they do not exist. Paths parameterised via
`${var.target_catalog}.${var.target_schema}` for per-environment isolation.

**Rationale**: Delta ACID guarantees consistency for the checkpoint post-commit write
pattern. Both tables are queryable via SQL for debugging and dashboards. No external
infrastructure required.

**Alternatives considered**: DBFS files (non-ACID, no Unity Catalog access control);
Redis/KV store (extra dependency); Databricks job tags (ephemeral, not durable).

---

## R-013 · Idempotency Verification

**Decision**: Re-running the pipeline with the same resume token (same batch) is safe.
The MERGE upserts identical values (no-op for unchanged rows), and the soft-delete flag
is already set (no-op for deleted rows). The audit log appends a second row, but data
state is unchanged.

**Test**: Re-run the job with the same parameters; assert `events_written = 0` in the
second audit row (all rows already at correct state); assert target table row count is
unchanged.

**Rationale**: Idempotency is guaranteed by the MERGE key (`_id`) and the deterministic
`clusterTime`-ordered input. The checkpoint is written post-merge; if the checkpoint
write fails, the next run re-processes the same batch — still idempotent.

---

## Summary: All NEEDS CLARIFICATION Resolved

| Code | Topic | Decision |
| --- | --- | --- |
| R-001 | Cursor strategy | New cursor per run via `resumeAfter` stored token |
| R-002 | Resume token storage | Delta `_checkpoints` table (ACID, queryable) |
| R-003 | Cursor expiry | Catch `OperationFailed`/`CursorNotFound`; fatal alert if oplog exceeded |
| R-004 | `resumeAfter` vs `startAfter` | `resumeAfter` normally; `startAfter` after invalidate |
| R-005 | Insert-then-delete race | Handled transparently by MERGE + soft-delete; no special-casing |
| R-006 | Collection invalidate | `invalidated` flag in `_checkpoints`; self-recover on collection recreation |
| R-007 | Full document | `postImage` (fallback: `updateLookup`) |
| R-008 | CDC write pattern | Delta MERGE on `_id`; soft-delete; `clusterTime`-ordered batch |
| R-009 | DAB task type | Python wheel task; Quartz cron `0 */15 * * * ?` |
| R-010 | Secrets | `{{secrets/${var.secret_scope}/key}}` syntax; scope name per-environment |
| R-011 | Checkpoint + audit storage | `_checkpoints` + `_ingestion_audit` Delta tables; paths parameterised |
| R-012 | Observability | DAB `email_notifications` + `health.rules` (RUN_DURATION_SECONDS > 900) |
| R-013 | Idempotency | Guaranteed by MERGE key + post-commit checkpoint write |
