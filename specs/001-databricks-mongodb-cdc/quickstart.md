# Quickstart: Databricks MongoDB CDC Ingestion

**Branch**: `001-databricks-mongodb-cdc`
**Date**: 2026-04-16

---

## Prerequisites

- Databricks CLI ≥ 0.200 installed and authenticated (`databricks configure`).
- Python 3.11 available locally for running unit tests.
- A MongoDB replica set or Atlas cluster with change streams enabled (requires oplog access).
- A Databricks secret scope created for the target environment.

---

## Setup

### 1. Store MongoDB credentials

```bash
databricks secrets put-secret dev-secrets mongodb-uri \
  --string-value "mongodb+srv://user:pass@cluster.example.net/"
```

### 2. Install dependencies and run unit tests locally

```bash
pip install -e ".[dev]"
pytest tests/unit/
```

All unit tests must pass before deployment.

### 3. Validate and deploy to dev

```bash
databricks bundle validate
databricks bundle deploy --target=dev
```

`bundle validate` must exit with zero errors (constitution requirement).

### 4. Trigger a test run on dev

```bash
databricks bundle run mongodb_cdc_ingestion \
  --target=dev \
  --params '{
    "mongo_database": "mydb",
    "mongo_collection": "mycollection",
    "target_table": "mycollection_cdc"
  }'
```

The `mongo_secret_scope`, `target_catalog`, and `target_schema` parameters are
pre-populated from the `dev` target defaults.

### 5. Verify the run

```sql
-- Check audit log
SELECT * FROM dev_catalog.cdc_dev._ingestion_audit
ORDER BY run_start DESC
LIMIT 5;

-- Check target table
SELECT * FROM dev_catalog.cdc_dev.mycollection_cdc
LIMIT 20;

-- Check checkpoint
SELECT * FROM dev_catalog.cdc_dev._checkpoints;
```

### 6. Run integration tests

```bash
pytest tests/integration/ --target=dev
```

Integration tests must pass before opening a PR or promoting to staging.

### 7. Promote to staging

```bash
databricks bundle deploy --target=staging
# Run manually to validate, then promote to prod via CI/CD
```

### 8. Promote to prod (CI/CD only)

Production deployments are triggered exclusively from the CI/CD pipeline.
Do **not** run `databricks bundle deploy --target=prod` locally.

---

## Scheduled Runs

The job is scheduled to run every 15 minutes via the cron expression declared in
`resources/jobs/mongodb_cdc_ingestion.yml`. No manual triggers are needed in normal
operation.

---

## Monitoring

Query the audit table to check recent run health:

```sql
SELECT
  collection_fqn,
  run_start,
  run_end,
  events_read,
  events_written,
  status,
  error_message
FROM prod_catalog.cdc_prod._ingestion_audit
WHERE collection_fqn = 'mydb.mycollection'
ORDER BY run_start DESC
LIMIT 10;
```

---

## Troubleshooting

| Symptom | Likely cause | Action |
| ------- | ------------ | ------ |
| Job fails immediately with secret error | Secret scope or key not found | Verify with `databricks secrets list-secrets <scope>` |
| `OperationFailure: resume token` error | MongoDB oplog window expired | Reset checkpoint row and plan a full re-sync (manual, out of POC scope) |
| No events written; `events_read = 0` | No recent changes in collection | Normal if collection is idle; confirm writes are occurring upstream |
| Checkpoint not updating | Merge or checkpoint write failed | Check `error_message` in `_ingestion_audit`; fix root cause and re-run |
| `bundle validate` fails | Schema mismatch or missing variable | Run `databricks bundle validate` locally and fix reported errors before deploying |
