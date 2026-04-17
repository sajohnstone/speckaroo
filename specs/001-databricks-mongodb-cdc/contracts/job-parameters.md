# Job Parameter Contract

**Job**: `mongodb_cdc_ingestion`
**Bundle resource**: `resources/jobs/mongodb_cdc_ingestion.yml`
**Date**: 2026-04-16

---

## Parameters

All parameters are passed at job runtime via the Databricks job task parameter interface.
No values are hard-coded in the bundle. Environment-specific defaults are injected
automatically via the `targets` block in `databricks.yml`.

| Parameter | Required | Default | Description |
| --------- | -------- | ------- | ----------- |
| `mongo_secret_scope` | Yes | _(env default)_ | Databricks secret scope containing MongoDB credentials |
| `mongo_connection_uri_secret_key` | Yes | `mongodb-uri` | Key within the scope for the connection URI |
| `mongo_database` | Yes | — | MongoDB database name |
| `mongo_collection` | Yes | — | MongoDB collection name to watch |
| `target_catalog` | Yes | _(env default)_ | Unity Catalog catalog for output tables |
| `target_schema` | Yes | _(env default)_ | Target schema within the catalog |
| `target_table` | Yes | — | Name of the Delta table for CDC events |
| `batch_window_minutes` | No | `15` | Max minutes of change events to consume per run |
| `max_events_per_run` | No | `10000` | Safety cap on events processed per run |

---

## Environment-Specific Defaults

Declared in the `targets` block of `databricks.yml` and injected at deploy time.
Do not override these manually.

| Parameter | dev | staging | prod |
| --------- | --- | ------- | ---- |
| `target_catalog` | `dev_catalog` | `staging_catalog` | `prod_catalog` |
| `target_schema` | `cdc_dev` | `cdc_staging` | `cdc_prod` |
| `mongo_secret_scope` | `dev-secrets` | `staging-secrets` | `prod-secrets` |

---

## Credential Handling

The MongoDB connection URI is **never** passed as a plaintext parameter value.

The job:

1. Reads `mongo_secret_scope` and `mongo_connection_uri_secret_key` from task parameters.
2. Calls `dbutils.secrets.get(scope=mongo_secret_scope, key=mongo_connection_uri_secret_key)`
   at runtime to obtain the URI.
3. The URI is held in memory only — never logged, stored, or surfaced in job output.

To register credentials before deploying:

```bash
databricks secrets put-secret <scope-name> mongodb-uri \
  --string-value "mongodb+srv://user:pass@host/"
```
