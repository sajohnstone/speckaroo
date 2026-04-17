# Implementation Plan: Databricks MongoDB CDC Ingestion

**Branch**: `001-databricks-mongodb-cdc` | **Date**: 2026-04-16 | **Spec**: [spec.md](spec.md)  
**Input**: Feature specification from `/specs/001-databricks-mongodb-cdc/spec.md`

## Summary

Build a Databricks Asset Bundle that ingests MongoDB change stream events (insert / update / delete) into Delta Lake on a 15-minute cron schedule. The pipeline opens a pymongo change stream per run using a stored resume token, merges captured events into a Delta table via MERGE (upsert + soft-delete), and writes per-run audit metrics to a dedicated Delta table. Three bundle targets (dev / staging / prod) deploy identical workflow topology with environment-parameterised compute and data paths.

---

## Technical Context

**Language/Version**: Python 3.11  
**Primary Dependencies**: pymongo 4.x (change stream client), pyspark (Delta writes), delta-spark (MERGE operations), Databricks Asset Bundle CLI ≥ 0.200  
**Storage**: MongoDB (source, read-only via change stream); Delta Lake / Unity Catalog (target — CDC event table, checkpoint table, audit table)  
**Testing**: pytest (unit + integration), ruff (lint/format)  
**Target Platform**: Databricks (Apache Spark; Python wheel task on classic cluster)  
**Project Type**: Data pipeline — batch CDC ingestion job  
**Performance Goals**: Sustain ≤ 10,000 change events per 15-minute run without degradation (POC baseline per SC-006)  
**Constraints**: 15-minute end-to-end latency SLA (FR-002); idempotent execution (FR-004, SC-003); zero event loss on restart (SC-002); failure alert within 5 minutes (SC-004)  
**Scale/Scope**: POC — single MongoDB collection per job run; horizontal scale and multi-collection parallelism are post-POC concerns

---

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-checked after Phase 1 design — all gates pass.*

| # | Principle | Status | Evidence / Justification |
|---|-----------|--------|--------------------------|
| I | **Bundle-First Architecture** — all resources as DAB YAML; no UI-only resources; secret refs via secret scopes; no plaintext credentials | ✅ PASS | Job, cluster, and schedule defined in `resources/jobs/mongodb_cdc_ingestion.yml`. MongoDB URI retrieved at runtime via `dbutils.secrets.get()`. No hardcoded values in YAML. |
| II | **Environment Parity** — three targets (dev/staging/prod); parameterised data paths; promotion via `databricks bundle deploy --target=<env>` only | ✅ PASS | `databricks.yml` defines `dev`, `staging`, `prod` targets. `target_catalog`, `target_schema`, `mongo_secret_scope` are per-target bundle variables. CI/CD enforces prod deploys. |
| III | **Workflow Idempotency** — merge/upsert semantics; checkpoints for safe retry | ✅ PASS | Delta MERGE keyed on `_id`. Soft-delete for DELETE events. Resume token stored post-merge. Re-running same batch produces identical output. |
| IV | **Test-First Data Pipelines** — unit tests before implementation; integration tests against `dev` before PR merge | ✅ PASS | Test structure defined: `tests/unit/` (runnable locally, no cluster), `tests/integration/` (deploys to `dev` via DAB). ≥ 80% coverage required per constitution. |
| V | **Observability & Alerting** — failure alerts configured; structured logs with job_run_id + task_key + record counts; audit Delta table; per-env isolation | ✅ PASS | `email_notifications.on_failure` and `health.rules` (RUN_DURATION_SECONDS > 900) in job YAML. `_ingestion_audit` Delta table written at every job exit. `_ingestion_audit` path parameterised per environment. |

**Constitution Check Result**: All five gates PASS. No violations; Complexity Tracking table is empty.

---

## Project Structure

### Documentation (this feature)

```text
specs/001-databricks-mongodb-cdc/
├── plan.md              # This file (/speckit.plan command output)
├── research.md          # Phase 0 output (/speckit.plan command)
├── data-model.md        # Phase 1 output (/speckit.plan command)
├── quickstart.md        # Phase 1 output (/speckit.plan command)
├── contracts/
│   └── job-parameters.md  # Phase 1 output (/speckit.plan command)
└── tasks.md             # Phase 2 output (/speckit.tasks command — NOT created by /speckit.plan)
```

### Source Code (repository root)

```text
databricks.yml              # Bundle root: targets, variables, schema version pin
resources/
└── jobs/
    └── mongodb_cdc_ingestion.yml  # Job definition: task, schedule, alerts, health rules

src/
└── cdc_pipeline/
    ├── __init__.py
    ├── main.py             # Entry point: parse args, orchestrate ingestion
    ├── reader.py           # MongoDB change stream reader (pymongo)
    ├── writer.py           # Delta Lake MERGE writer (delta-spark)
    ├── checkpoint.py       # Resume token read/write (_checkpoints table)
    └── audit.py            # Per-run audit row writer (_ingestion_audit table)

tests/
├── unit/
│   ├── test_reader.py      # Change stream cursor logic (mock pymongo)
│   ├── test_writer.py      # MERGE logic (local Spark / fixture DataFrames)
│   ├── test_checkpoint.py  # Resume token serialisation/deserialisation
│   └── test_audit.py       # Audit row schema validation
└── integration/
    └── test_e2e.py         # End-to-end: deploy to dev, insert→update→delete, verify Delta

setup.py                    # Python wheel build configuration
pyproject.toml              # ruff, pytest configuration
```

**Structure Decision**: Single project (Option 1 default). No frontend or mobile layer. Spark logic lives in a Python wheel task (`src/cdc_pipeline/`) — not in notebooks — to satisfy Constitution Principle IV (testability) and Development Workflow requirements (no exploratory notebook code in production tasks). The bundle root manages infrastructure; `src/` manages application logic.

---

## Phase 0 Artifacts

All NEEDS CLARIFICATION items resolved in [research.md](research.md). Key decisions:

| Decision | Choice | Ref |
|----------|--------|-----|
| Cursor strategy | New cursor per run via `resumeAfter` stored token | R-001 |
| Resume token storage | Delta `_checkpoints` table (ACID, queryable) | R-002 |
| Cursor expiry handling | Catch `OperationFailed`/`CursorNotFound`; fatal alert if oplog exceeded | R-003 |
| Full document strategy | `fullDocument: postImage` (fallback: `updateLookup`) | R-007 |
| CDC write pattern | Delta MERGE on `_id`; soft-delete for DELETE events | R-008 |
| Event ordering | Sort batch by `clusterTime` before MERGE | R-008 |
| DAB task type | Python wheel task (`python_wheel_task`); no notebook tasks | R-009 |
| Secrets | `{{secrets/${var.secret_scope}/key}}` syntax; no plaintext | R-010 |
| Audit log | Append-only Delta `_ingestion_audit` table | R-011 |
| Alerting | DAB `email_notifications` + `health.rules` (RUN_DURATION_SECONDS > 900) | R-012 |
| Invalidate events | Flag in `_checkpoints.invalidated`; fresh stream on next run | R-006 |

---

## Phase 1 Artifacts

All Phase 1 design documents generated:

| Artifact | Path | Description |
|----------|------|-------------|
| Data model | [data-model.md](data-model.md) | Three Delta tables: CDC event table, `_checkpoints`, `_ingestion_audit`; state transitions; validation rules |
| Job contract | [contracts/job-parameters.md](contracts/job-parameters.md) | All runtime parameters; environment defaults; credential handling protocol |
| Quickstart | [quickstart.md](quickstart.md) | Step-by-step: store secrets → test locally → deploy dev → verify → promote |

### Key Design Decisions

**CDC event table schema** (stored in `<target_catalog>.<target_schema>.<target_table>`):
- Stores full MongoDB document as `_raw_document` (JSON string) — avoids schema coupling in POC.
- Five CDC metadata columns: `_cdc_op`, `_cdc_ts`, `_cdc_ingested_at`, `_cdc_deleted`, `_cdc_deleted_at`.
- Partitioned daily on `_cdc_ts` for efficient time-range queries.
- MERGE keyed on `_id`; events ordered by `clusterTime` before merge to preserve per-document ordering.

**Checkpoint table** (`_checkpoints`):
- One row per `collection_fqn` (`<database>.<collection>`).
- `resume_token` column stores JSON-serialised BSON resume token.
- Written atomically *after* successful data MERGE (post-commit checkpoint pattern guarantees idempotency).
- `invalidated` column (BOOLEAN) flags streams that received an `invalidate` event (collection drop/rename).

**Audit table** (`_ingestion_audit`):
- Append-only. One row written at every job exit (success or failure).
- Captures `job_run_id` (from `DATABRICKS_RUN_ID` env var), `task_key` (from `DATABRICKS_JOB_ID`), record counts, duration, and error detail.
- Path parameterised via `${var.target_catalog}.${var.audit_schema}._ingestion_audit` for per-environment isolation.

**Constitution Check (post-design re-evaluation)**: All five gates still PASS. No new violations introduced by Phase 1 design.

---

## Complexity Tracking

> No violations to justify. All Constitution gates pass. Table intentionally empty.
