# Data Reconciliation Framework (source-to-target checks · Airflow quality gate)

![CI](https://github.com/saraswativegesna11-lang/data-reconciliation-framework/actions/workflows/ci.yml/badge.svg)

A small, tested framework that answers **"did the data arrive complete and unchanged?"** after a migration or a daily load. It compares a source (for example Oracle or Postgres) with a target (for example Parquet or Delta in a lakehouse) using row counts, duplicate keys, key completeness, null counts, measure totals and row-level hashes. An **Airflow DAG** uses it as a gate, so a bad load is never published to reporting.

> **Representative portfolio project.** Written from scratch with synthetic data. It contains no employer or client code, data or schemas.

## Business problem

Warehouse-to-lakehouse migrations and daily ELT loads fail in quiet ways: one dropped row, a duplicated key, an amount changed by a type conversion, a value lost to NULL. Row counts alone miss most of these. In the demo below, a dropped row and a duplicated row cancel each other out in the count. Finance and regulatory reports need proof that totals tie out before anyone consumes them.

## How it works

```mermaid
flowchart LR
    S[(Source DB<br/>Oracle / Postgres / SQLite)] --> X[extract_and_load<br/>partition = logical date]
    X --> T[(Target<br/>Parquet / Delta)]
    S --> R[reconcile]
    T --> R
    R -->|all checks pass| P[publish]
    R -->|any check fails| F[fail task + JSON report<br/>retries / alert]
```

| Check | Catches |
|---|---|
| `row_count` (with optional % tolerance) | Gross load failures |
| `duplicate_keys` | Re-runs that appended instead of overwrote, bad joins |
| `missing_in_target` / `extra_in_target` | Dropped or orphan records (with sample keys) |
| `null_counts` | Values lost in type conversion or mapping |
| `column_totals` | Amounts that don't tie out (absolute tolerance) |
| `row_hash` | Any changed value on matched keys. Values are normalized first, so `10.0` vs `10.00` or trailing spaces aren't false alarms. |

For very large tables, `sql_templates.py` generates aggregate-only SQL (profile and key-diff via `FULL OUTER JOIN`) that runs inside the database or Databricks SQL, so only summary rows are moved.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
PYTHONPATH=src python examples/build_demo.py
```

The demo migrates 1,000 synthetic orders and injects four defects. Output (abridged):

```text
row_count          PASS  {"source": 1000, "target": 1000}
duplicate_keys     FAIL  {"target": 1, "sample": [["42"]]}
missing_in_target  FAIL  {"count": 1, "sample": [["17"]]}
null_counts        FAIL  {"status": {"source": 0, "target": 1}}
column_totals      FAIL  {"amount": {"source": 429764.82, "target": 429921.14, "diff": 156.32}}
row_hash           FAIL  {"compared": 999, "mismatched": 2, "sample": [["99"], ["120"]]}
```

The CLI returns exit code `1` on failure, so it can gate any scheduler or CI step:

```bash
PYTHONPATH=src python -m recon.cli --source-db source.db --source-query "SELECT * FROM orders" \
  --target-parquet orders.parquet --keys order_id --measures amount --report reports/orders.json
```

## Airflow

`dags/orders_migration_recon.py` uses the TaskFlow API: `extract_and_load` overwrites the partition for the logical date (idempotent, `catchup=True` for backfills), `reconcile_partition` raises `AirflowFailException` with the JSON report when any check fails, and `publish` runs only after a clean reconciliation. Retries and failure e-mails are set in `default_args`. The source connection URL is read from the `RECON_SOURCE_URL` environment variable or an Airflow Connection, never from code.

## Tests

`pytest -v` covers: identical data passes; type and whitespace noise doesn't cause false failures; each defect type is detected with the right sample keys; duplicates; count tolerance; CLI exit codes and report file; the SQL templates (run against SQLite); and DAG syntax.

## Limitations and next steps

- The in-memory engine suits tables up to a few million rows. Beyond that, use the SQL templates or a Spark port of the same checks.
- Add per-column tolerances and date-truncation rules.
- Write reports to an audit table and show trends on a dashboard.

## License

MIT
