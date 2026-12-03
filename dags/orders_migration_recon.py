"""Airflow DAG: daily load of an operational table into the lakehouse, gated by reconciliation.

extract_and_load -> reconcile -> (publish | fail with report)

The publish step only runs when every reconciliation check passes, so a bad load
never reaches reporting consumers. Retries, a backfill-friendly logical date and
failure notifications are configured in default_args.

Connection URLs come from Airflow Connections / environment variables.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException

SOURCE_QUERY = "SELECT order_id, customer_id, amount, status, order_date FROM orders WHERE order_date = '{ds}'"
TARGET_ROOT = "/data/lakehouse/silver/orders"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=True,                # supports backfills: one run per business date
    max_active_runs=3,
    default_args=default_args,
    tags=["migration", "reconciliation"],
)
def orders_migration_recon():
    @task
    def extract_and_load(ds: str | None = None) -> str:
        from recon.connectors import from_sqlalchemy

        df = from_sqlalchemy("RECON_SOURCE_URL", SOURCE_QUERY.format(ds=ds))
        path = f"{TARGET_ROOT}/order_date={ds}/part-000.parquet"
        df.to_parquet(path, index=False)   # idempotent: overwrites the partition for this date
        return path

    @task
    def reconcile_partition(path: str, ds: str | None = None) -> dict:
        import json

        from recon import ReconConfig, reconcile
        from recon.connectors import from_parquet, from_sqlalchemy

        cfg = ReconConfig(f"orders_{ds}", keys=["order_id"], measures=["amount"])
        report = reconcile(from_sqlalchemy("RECON_SOURCE_URL", SOURCE_QUERY.format(ds=ds)), from_parquet(path), cfg)
        if not report.passed:
            raise AirflowFailException(f"Reconciliation failed: {report.failed_checks()}\n{report.to_json()}")
        return json.loads(report.to_json())

    @task
    def publish(report: dict, ds: str | None = None) -> None:
        # e.g. register the partition / flip a view to the new date
        print(f"Publishing orders for {ds}: {report['source_rows']} rows reconciled")

    publish(reconcile_partition(extract_and_load()))


orders_migration_recon()
