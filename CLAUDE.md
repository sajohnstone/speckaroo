# speckaroo Development Guidelines

Auto-generated from all feature plans. Last updated: 2026-04-17

## Active Technologies
- Python 3.11 + pymongo 4.x (change stream client), pyspark (Delta writes), delta-spark (MERGE operations), Databricks Asset Bundle CLI ≥ 0.200 (001-databricks-mongodb-cdc)
- MongoDB (source, read-only via change stream); Delta Lake / Unity Catalog (target — CDC event table, checkpoint table, audit table) (001-databricks-mongodb-cdc)

- Python 3.11 + pymongo 4.x (change stream client), pyspark (Delta writes), delta-spark (merge operations) (001-databricks-mongodb-cdc)

## Project Structure

```text
src/
tests/
```

## Commands

cd src && pytest && ruff check .

## Code Style

Python 3.11: Follow standard conventions

## Recent Changes
- 001-databricks-mongodb-cdc: Added Python 3.11 + pymongo 4.x (change stream client), pyspark (Delta writes), delta-spark (MERGE operations), Databricks Asset Bundle CLI ≥ 0.200

- 001-databricks-mongodb-cdc: Added Python 3.11 + pymongo 4.x (change stream client), pyspark (Delta writes), delta-spark (merge operations)

<!-- MANUAL ADDITIONS START -->
<!-- MANUAL ADDITIONS END -->
