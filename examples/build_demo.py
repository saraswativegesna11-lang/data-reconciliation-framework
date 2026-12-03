"""Build a synthetic source DB and a migrated Parquet target with injected defects,
then reconcile them. Shows what a failing report looks like.

    PYTHONPATH=src python examples/build_demo.py
"""

from __future__ import annotations

import random
import sqlite3
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from recon import ReconConfig, reconcile  # noqa: E402


def build(workdir: Path, n: int = 1000, seed: int = 3, inject_defects: bool = True) -> tuple[Path, Path]:
    rnd = random.Random(seed)
    workdir.mkdir(parents=True, exist_ok=True)
    src = pd.DataFrame({
        "order_id": range(1, n + 1),
        "customer_id": [f"C{rnd.randint(1, 200):04d}" for _ in range(n)],
        "amount": [round(rnd.uniform(5, 900), 2) for _ in range(n)],
        "status": [rnd.choice(["NEW", "SHIPPED", "RETURNED"]) for _ in range(n)],
        "order_date": "2026-03-01",
    })
    db = workdir / "source.db"
    db.unlink(missing_ok=True)
    with sqlite3.connect(db) as conn:
        src.to_sql("orders", conn, index=False)

    tgt = src.copy()
    if inject_defects:
        tgt = tgt[tgt.order_id != 17]                                   # dropped row
        tgt = pd.concat([tgt, tgt[tgt.order_id == 42]])                 # duplicated row
        tgt.loc[tgt.order_id == 99, "amount"] = tgt.loc[tgt.order_id == 99, "amount"] + 10  # changed value
        tgt.loc[tgt.order_id == 120, "status"] = None                   # lost value
    pq = workdir / "orders.parquet"
    tgt.to_parquet(pq, index=False)
    return db, pq


if __name__ == "__main__":
    db, pq = build(Path("reports/demo"))
    with sqlite3.connect(db) as conn:
        source = pd.read_sql_query("SELECT * FROM orders", conn)
    report = reconcile(source, pd.read_parquet(pq), ReconConfig("orders_demo", ["order_id"], measures=["amount"]))
    print(report.to_json())
    print("PASSED" if report.passed else f"FAILED: {report.failed_checks()}")
