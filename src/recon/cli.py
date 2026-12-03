"""python -m recon.cli --source-db src.db --source-query "select * from orders" \
       --target-parquet out/orders.parquet --keys order_id --measures amount --report reports/orders.json"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from recon.connectors import from_parquet, from_sqlite
from recon.engine import ReconConfig, reconcile


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", default="recon")
    ap.add_argument("--source-db", required=True)
    ap.add_argument("--source-query", required=True)
    ap.add_argument("--target-parquet", required=True)
    ap.add_argument("--keys", required=True, help="comma-separated")
    ap.add_argument("--measures", default="")
    ap.add_argument("--report")
    a = ap.parse_args(argv)
    cfg = ReconConfig(a.name, a.keys.split(","), measures=[m for m in a.measures.split(",") if m])
    report = reconcile(from_sqlite(a.source_db, a.source_query), from_parquet(a.target_parquet), cfg)
    if a.report:
        Path(a.report).parent.mkdir(parents=True, exist_ok=True)
        Path(a.report).write_text(report.to_json())
    print(report.to_json())
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
