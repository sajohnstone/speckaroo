# Tasks: Databricks MongoDB CDC Ingestion

**Input**: Design documents from `/specs/001-databricks-mongodb-cdc/`  
**Branch**: `001-databricks-mongodb-cdc`  
**Date**: 2026-04-17  
**Prerequisites**: plan.md ✅, spec.md ✅, research.md ✅, data-model.md ✅, contracts/job-parameters.md ✅, quickstart.md ✅

**Tests**: Included — Constitution Principle IV (Test-First Data Pipelines) requires unit tests written and failing **before** implementation begins.

**Organization**: Tasks are grouped by user story (P1 → P3) to enable independent implementation and validation of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no blocking dependencies)
- **[US#]**: Which user story this task serves
- Exact file paths included in all task descriptions

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Project initialization, directory structure, packaging, and DAB bundle skeleton.

- [ ] T001 Create directory structure per plan.md: `src/cdc_pipeline/`, `tests/unit/`, `tests/integration/`, `resources/jobs/`
- [ ] T002 Create `setup.py` with `cdc_pipeline` wheel entry point and dependencies: `pymongo>=4.0`, `delta-spark`, `pyspark`
- [ ] T003 [P] Create `pyproject.toml` with `ruff` and `pytest` configuration (source root `src/`, test paths `tests/`)
- [ ] T004 Create `databricks.yml` bundle root: pin `databricks_cli_version`, define `bundle.name`, declare `dev` / `staging` / `prod` targets with `target_catalog`, `target_schema`, `audit_schema`, `mongo_secret_scope`, `job_pause_status` variables per environment

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core DAB job definition and Python package skeleton that all user story phases depend on.

**⚠️ CRITICAL**: No user story work can begin until this phase is complete.

- [ ] T005 Create `resources/jobs/mongodb_cdc_ingestion.yml`: define `python_wheel_task` entry point, Quartz cron `0 */15 * * * ?`, all job parameters from `contracts/job-parameters.md`, `pause_status: ${var.job_pause_status}`, cluster config parameterised via `${var.cluster_node_type}` and `${var.cluster_num_workers}`
- [ ] T006 [P] Create `src/cdc_pipeline/__init__.py` and stub modules: `main.py` (entry point, `argparse` skeleton), `reader.py`, `writer.py`, `checkpoint.py`, `audit.py` — each with a module-level docstring and a `NotImplementedError` placeholder function
- [ ] T007 Run `databricks bundle validate` from repo root and confirm exit code 0 (fix any YAML schema errors before proceeding)

**Checkpoint**: Bundle validates cleanly; package installs locally via `pip install -e .`

---

## Phase 3: User Story 1 — Access Current MongoDB Data (Priority: P1) 🎯 MVP

**Goal**: Insert, update, and delete events from MongoDB appear in the Delta target table within the 15-minute latency window.

**Independent Test**: Insert a document into a monitored MongoDB collection, run the job, assert the row appears in `<target_catalog>.<target_schema>.<target_table>`. Update the document; re-run; assert `_cdc_op='update'` and `_raw_document` reflects the new state. Delete the document; re-run; assert `_cdc_deleted=true` and `_cdc_deleted_at` is set.

### Tests for User Story 1 ⚠️ Write FIRST — must FAIL before implementation

- [ ] T008 [P] [US1] Write unit tests for `reader.py` in `tests/unit/test_reader.py`: mock `pymongo.collection.Collection.watch()`, assert `read_events()` returns a list of normalized dicts with keys `_id`, `op`, `full_document`, `cluster_time`; assert `updateLookup` fallback path is exercised when `postImage` is absent
- [ ] T009 [P] [US1] Write unit tests for `writer.py` in `tests/unit/test_writer.py`: use a local `SparkSession` with an in-memory Delta table fixture; assert `merge_events()` upserts an insert event (new row created), upserts an update event (row updated), applies soft-delete for a delete event (`_cdc_deleted=true`, `_cdc_deleted_at` set); assert no duplicate rows on re-merge of same batch
- [ ] T010 [P] [US1] Write integration test skeleton in `tests/integration/test_e2e.py`: define `test_insert_update_delete_flow()` that connects to MongoDB dev instance, inserts/updates/deletes a document, invokes `main.run()`, and asserts rows in the dev Delta target table (tests should fail until implementation complete)

### Implementation for User Story 1

- [ ] T011 [US1] Implement `reader.py` — `read_events(collection, resume_token, batch_window_minutes, max_events)` in `src/cdc_pipeline/reader.py`: open change stream with `fullDocument="postImage"`, fall back to `updateLookup` with WARNING log, consume events up to `max_events` or wall-clock `batch_window_minutes`, normalize each event to `{_id, op, full_document, cluster_time, raw_resume_token}`
- [ ] T012 [US1] Implement `writer.py` — `merge_events(spark, events, target_path)` in `src/cdc_pipeline/writer.py`: convert events list to PySpark DataFrame sorted by `cluster_time`, create target Delta table if not exists (schema from `data-model.md`), execute `DeltaTable.merge()` keyed on `_id` with WHEN MATCHED and WHEN NOT MATCHED clauses; handle delete events as soft-delete (`_cdc_deleted=true`, `_cdc_deleted_at`)
- [ ] T013 [US1] Implement `main.py` entry point in `src/cdc_pipeline/main.py`: parse args (`mongo_secret_scope`, `mongo_connection_uri_secret_key`, `mongo_database`, `mongo_collection`, `target_catalog`, `target_schema`, `target_table`, `batch_window_minutes`, `max_events_per_run`); retrieve MongoDB URI via `dbutils.secrets.get(scope, key)` — never log or store; wire `reader.read_events()` → `writer.merge_events()`; basic error propagation
- [ ] T014 [US1] Verify unit tests T008 and T009 pass: run `cd src && pytest tests/unit/test_reader.py tests/unit/test_writer.py -v` and confirm all assertions green

**Checkpoint**: Run job on dev with a test collection. Verify insert/update/delete each appear correctly in the Delta table. Confirm `_cdc_op`, `_cdc_ts`, `_raw_document`, and `_cdc_deleted` columns are populated as specified in `data-model.md`.

---

## Phase 4: User Story 2 — Reliable Resume After Failure (Priority: P2)

**Goal**: The pipeline resumes from the last successfully processed position after any failure — no events lost, no duplicates created.

**Independent Test**: Run the job, capture the current resume token from `_checkpoints`. Manually interrupt a second run mid-execution. Restart; verify the audit log shows the same `events_read` total as the pre-interrupted run, and the target table has no duplicate rows.

### Tests for User Story 2 ⚠️ Write FIRST — must FAIL before implementation

- [ ] T015 [P] [US2] Write unit tests for `checkpoint.py` in `tests/unit/test_checkpoint.py`: assert `read_checkpoint()` returns `(None, False)` when no row exists (first run); assert `write_checkpoint()` upserts the token row; assert `set_invalidated()` sets `invalidated=true` in the row; assert `clear_invalidated()` resets `invalidated=false` and clears token; assert that on `invalidated=true`, `read_checkpoint()` returns `(None, True)` signalling a fresh stream is needed
- [ ] T016 [US2] Add resume-after-failure integration test to `tests/integration/test_e2e.py`: `test_resume_after_interruption()` — run job once to establish checkpoint, simulate interruption by raising mid-run, restart job, query `_ingestion_audit` and assert second run `events_read` covers only events since checkpoint; assert no duplicate rows in target table

### Implementation for User Story 2

- [ ] T017 [US2] Implement `checkpoint.py` in `src/cdc_pipeline/checkpoint.py`: `read_checkpoint(spark, checkpoint_table_path, collection_fqn)` → `(resume_token_dict | None, invalidated: bool)`; `write_checkpoint(spark, ..., token, invalidated)` → upsert row; `set_invalidated(spark, ...)` → set flag; create `_checkpoints` Delta table if not exists (schema from `data-model.md`)
- [ ] T018 [US2] Integrate `checkpoint.py` into `main.py` in `src/cdc_pipeline/main.py`: before reader, call `read_checkpoint()` — if `invalidated=True` open fresh stream (no token / `startAfter` semantics), else use `resumeAfter(token)`; after successful `merge_events()`, call `write_checkpoint()` with last batch resume token; on `pymongo.errors.InvalidatedChangeStream` (invalidate event), call `set_invalidated()` and exit gracefully with structured error log
- [ ] T019 [US2] Add cursor expiry error handling in `reader.py` in `src/cdc_pipeline/reader.py`: catch `pymongo.errors.OperationFailure` and `pymongo.errors.CursorNotFound`; retry open stream once with same token; on second failure, raise `CheckpointExpiredError` with message "MongoDB oplog window exceeded — manual checkpoint reset required"
- [ ] T020 [US2] Verify unit test T015 passes: run `cd src && pytest tests/unit/test_checkpoint.py -v` and confirm all assertions green
- [ ] T021 [US2] Verify idempotency: run the job twice with identical parameters on dev, assert second audit row has `events_written=0` and target table row count is unchanged

**Checkpoint**: Pipeline survives restart without data loss. Re-run with same inputs produces identical output. Collection drop is handled gracefully with `invalidated` flag set.

---

## Phase 5: User Story 3 — Monitor Pipeline Health (Priority: P3)

**Goal**: On-call engineers receive failure alerts within 5 minutes; per-run metrics are queryable per environment.

**Independent Test**: Induce a job failure (bad credentials); verify email alert fires within 5 minutes. Run a successful job; query `_ingestion_audit` on dev and verify `events_read`, `events_written`, `run_start`, `run_end`, and `status` are populated.

### Tests for User Story 3 ⚠️ Write FIRST — must FAIL before implementation

- [ ] T022 [P] [US3] Write unit tests for `audit.py` in `tests/unit/test_audit.py`: assert `write_audit_row()` writes a row with correct schema (all columns non-null except `error_message` on success); assert `error_message` is populated on failure path; assert `status='success'` / `status='failure'` set correctly; assert `_ingestion_audit` table is created if not exists
- [ ] T023 [US3] Run full unit test suite with coverage: `cd src && pytest tests/unit/ --cov=cdc_pipeline --cov-report=term-missing` — confirm all four modules covered and overall coverage ≥ 80% (constitution gate IV); fix any gaps before proceeding

### Implementation for User Story 3

- [ ] T024 [P] [US3] Implement `audit.py` in `src/cdc_pipeline/audit.py`: `write_audit_row(spark, audit_table_path, job_run_id, task_key, collection_fqn, run_start, run_end, events_read, events_written, events_rejected, status, error_message)` — append one row to `_ingestion_audit` Delta table; create table if not exists (schema from `data-model.md`); capture `job_run_id` from `os.environ["DATABRICKS_RUN_ID"]` and `task_key` from `os.environ["DATABRICKS_JOB_ID"]`
- [ ] T025 [US3] Integrate `audit.py` into `main.py` in `src/cdc_pipeline/main.py`: wrap full pipeline execution in `try/finally`; capture `run_start` at entry; in `finally` block, calculate `run_end`, `status`, and `error_message`; always call `write_audit_row()` regardless of success or failure
- [ ] T026 [US3] Add alerting config to `resources/jobs/mongodb_cdc_ingestion.yml`: `email_notifications.on_failure` (reference `${var.alert_email}` declared per target); `health.rules` with `metric: RUN_DURATION_SECONDS, op: GREATER_THAN, value: 900` (SLA breach alert)
- [ ] T027 [US3] Parameterise audit table path in `databricks.yml`: add `audit_schema` variable per target (`cdc_dev`, `cdc_staging`, `cdc_prod`); thread `${var.target_catalog}.${var.audit_schema}._ingestion_audit` as a job parameter `audit_table` through `resources/jobs/mongodb_cdc_ingestion.yml`; update `main.py` to read `audit_table` from args
- [ ] T028 [US3] Run integration test `tests/integration/test_e2e.py::test_insert_update_delete_flow` on dev: deploy bundle (`databricks bundle deploy --target=dev`), trigger job run, wait for completion, query `_ingestion_audit` on dev and assert row present with `status='success'` and correct counts

**Checkpoint**: All three user stories functional. Failure alert fires within 5 minutes of induced failure. Per-run metrics are queryable and isolated per environment.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Constitution gate validation, quickstart end-to-end check, and monitoring query artifact.

- [ ] T029 [P] Run `databricks bundle validate` from repo root and confirm zero errors — required before any PR is opened (constitution Deployment Policy gate)
- [ ] T030 [P] Run full quality check: `cd src && pytest && ruff check .` — all tests pass, no lint errors (constitution gate IV)
- [ ] T031 Run quickstart.md end-to-end validation on dev: follow all steps (store secrets → `bundle validate` → `bundle deploy --target=dev` → trigger test run with sample params → verify audit table → run integration tests)
- [ ] T032 [P] Create `resources/monitoring/queries.sql` with SQL queries for ingestion health dashboard: last 10 runs per collection, failure rate by day, SLA breach detection (`run_end - run_start > INTERVAL 15 MINUTES`), events_written vs events_read ratio

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies — start immediately
- **Foundational (Phase 2)**: Requires Phase 1 complete — **BLOCKS all user story phases**
- **User Story Phases (3–5)**: All require Phase 2 complete; can proceed in priority order (P1 → P2 → P3) or in parallel with multiple developers
- **Polish (Phase 6)**: Requires all desired user story phases complete

### User Story Dependencies

- **User Story 1 (P1)**: Can start immediately after Phase 2. No dependency on US2 or US3.
- **User Story 2 (P2)**: Can start after Phase 2. Integrates with `reader.py` and `main.py` from US1 — begin US2 only after US1 implementation tasks (T011–T013) are complete, or coordinate on stubs.
- **User Story 3 (P3)**: Can start after Phase 2. `audit.py` is independent; integration into `main.py` (T025) requires the try/finally structure from US2 (T018) to be in place.

### Within Each Phase

- Constitution IV: Unit tests (T008, T009, T015, T022) **must be written and failing** before corresponding implementation tasks start
- Models (checkpoint table, audit table) created by the job at runtime; DDL is in `writer.py` / `checkpoint.py` / `audit.py`
- `main.py` is incrementally extended across phases — coordinate to avoid conflicts

### Parallel Opportunities

- T008, T009, T010 can run in parallel (different files)
- T011, T012 can run in parallel (reader and writer are independent)
- T015 and T016 can run in parallel (tests are independent files)
- T022 and T023 can overlap if coverage run is deferred to after T022 implementation
- T024 (audit) and T026 (alerting config) can run in parallel (different files)
- T029, T030, T032 can run in parallel in Phase 6

---

## Parallel Example: User Story 1

```bash
# Step 1: Write tests in parallel (both start together)
Task T008: "Write unit tests for reader.py in tests/unit/test_reader.py"
Task T009: "Write unit tests for writer.py in tests/unit/test_writer.py"
Task T010: "Write integration test skeleton in tests/integration/test_e2e.py"

# Step 2: Implement in parallel once tests exist and fail
Task T011: "Implement reader.py in src/cdc_pipeline/reader.py"
Task T012: "Implement writer.py in src/cdc_pipeline/writer.py"

# Step 3: Wire together sequentially (depends on T011 + T012)
Task T013: "Implement main.py entry point in src/cdc_pipeline/main.py"

# Step 4: Verify
Task T014: "Verify unit tests T008 and T009 pass"
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1: Setup (T001–T004)
2. Complete Phase 2: Foundational (T005–T007) — CRITICAL, blocks everything
3. Write US1 tests first (T008–T010) — confirm they fail
4. Implement US1 (T011–T013)
5. Verify US1 tests pass (T014)
6. **STOP and VALIDATE**: Insert/update/delete in MongoDB dev; assert rows in Delta table
7. Deploy/demo MVP if ready

### Incremental Delivery

1. Setup + Foundational → bundle validates, package installs
2. US1 → basic CDC flow working → MVP demo
3. US2 → add checkpoint-based resume → production-safe
4. US3 → add audit + alerting → production-observable
5. Polish → constitution gates all green → PR ready

### Parallel Team Strategy

With multiple developers after Phase 2 completes:

- **Developer A**: User Story 1 (T008–T014) — reader, writer, main
- **Developer B**: User Story 2 tests (T015–T016) while A implements, then checkpoint (T017–T021)
- **Developer C**: User Story 3 (T022–T028) — audit, alerting, integration test

---

## Notes

- `[P]` tasks operate on different files with no blocking inter-dependencies
- `[US#]` label maps each task to a specific user story for traceability
- Constitution IV mandates test-first: write unit tests, confirm they FAIL, then implement
- Commit after each phase or logical group
- Run `databricks bundle validate` after any change to `databricks.yml` or `resources/`
- The `_checkpoints`, `_ingestion_audit`, and target Delta tables are created by the job at runtime — no migration scripts needed
- MongoDB credentials are never logged, stored, or passed as plaintext at any point
