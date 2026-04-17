# Data Model: Databricks MongoDB CDC Ingestion

**Phase**: 1 — Design
**Branch**: `001-databricks-mongodb-cdc`
**Date**: 2026-04-16

---

## Tables

All tables are created in the target schema supplied at runtime
(`<target_catalog>.<target_schema>`). The job creates them if they do not exist.

---

### 1. CDC Event Landing Table — `<target_table>`

The primary output of the ingestion job. One row per MongoDB document (current state),
enriched with CDC metadata. Soft-delete is used for document deletions.

| Column | Type | Nullable | Description |
| ------ | ---- | -------- | ----------- |
| `_id` | STRING | No | MongoDB document `_id` serialised as string. Merge key. |
| `_cdc_op` | STRING | No | Last operation: `insert`, `update`, `delete` |
| `_cdc_ts` | TIMESTAMP | No | MongoDB cluster time of the change event |
| `_cdc_ingested_at` | TIMESTAMP | No | Wall-clock time this row was written to Delta |
| `_cdc_deleted` | BOOLEAN | No | `true` if the source document has been deleted |
| `_cdc_deleted_at` | TIMESTAMP | Yes | Timestamp of deletion; `null` if not deleted |
| `_raw_document` | STRING | Yes | Full document as JSON at time of change; `null` for deletes |

**Merge key**: `_id`

**Partitioning**: Daily on `_cdc_ts` (`PARTITIONED BY (DATE(_cdc_ts))`). Supports
efficient time-range queries and pruning.

**Notes**:

- `_raw_document` stores the full MongoDB document as a JSON string. Downstream consumers
  use `from_json` / `parse_json` to extract typed fields. This avoids schema coupling in
  the POC; typed columns can be promoted in a follow-up.
- `replace` events from MongoDB (full document replacement) are treated identically to
  `update` — merged via upsert.

---

### 2. Checkpoint Table — `_checkpoints`

One row per monitored collection. Updated atomically after each successful batch merge.

| Column | Type | Nullable | Description |
| ------ | ---- | -------- | ----------- |
| `collection_fqn` | STRING | No | `<database>.<collection>`. Primary key. |
| `resume_token` | STRING | No | JSON-serialised MongoDB change stream resume token |
| `updated_at` | TIMESTAMP | No | When this checkpoint was last written |

**Merge key**: `collection_fqn`

---

### 3. Ingestion Audit Table — `_ingestion_audit`

One row per job run. Written at job exit regardless of success or failure.

| Column | Type | Nullable | Description |
| ------ | ---- | -------- | ----------- |
| `job_run_id` | STRING | No | Databricks job run ID from task context |
| `task_key` | STRING | No | Databricks task key |
| `collection_fqn` | STRING | No | Source: `<database>.<collection>` |
| `run_start` | TIMESTAMP | No | Job run start time |
| `run_end` | TIMESTAMP | No | Job run end time |
| `events_read` | LONG | No | Change events consumed from MongoDB |
| `events_written` | LONG | No | Rows successfully merged to target table |
| `events_rejected` | LONG | No | Events skipped or failed during processing |
| `status` | STRING | No | `success`, `failure`, or `partial` |
| `error_message` | STRING | Yes | Error detail on failure; `null` on success |

**Write mode**: Append-only (each run produces a new row).

---

## State Transitions

### Document lifecycle in `<target_table>`

```
[Not present]
    -- insert event -->  Row created  (_cdc_op='insert', _cdc_deleted=false)
    -- update event -->  Row merged   (_cdc_op='update', _raw_document updated)
    -- delete event -->  Row updated  (_cdc_op='delete', _cdc_deleted=true, _cdc_deleted_at set)
```

### Checkpoint lifecycle in `_checkpoints`

```
[No row]      -- first run    -->  Row created with initial resume token
[Row exists]  -- each run     -->  resume_token and updated_at updated on success
[Row exists]  -- cursor gone  -->  Job fails; checkpoint NOT updated (manual reset required)
```

---

## Validation Rules

- `_id` must be non-null (every MongoDB document has an `_id`).
- `_cdc_op` must be one of `insert`, `update`, `delete`.
- `_cdc_ts` must be non-null.
- `_raw_document` must be `null` when `_cdc_deleted = true`.
- `events_read >= events_written + events_rejected` (audit integrity invariant).
