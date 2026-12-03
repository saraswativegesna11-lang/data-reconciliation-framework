import ast
import sqlite3
import sys
from pathlib import Path

import pandas as pd

from recon import ReconConfig, reconcile
from recon.cli import main as cli_main
from recon.sql_templates import key_diff_sql, profile_sql

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "examples"))
from build_demo import build  # noqa: E402


def test_demo_detects_injected_defects(tmp_path):
    db, pq = build(tmp_path)
    with sqlite3.connect(db) as conn:
        src = pd.read_sql_query("SELECT * FROM orders", conn)
    r = reconcile(src, pd.read_parquet(pq), ReconConfig("demo", ["order_id"], measures=["amount"]))
    assert set(r.failed_checks()) == {
        "duplicate_keys", "missing_in_target", "null_counts", "column_totals", "row_hash"
    }  # 1000 vs 1000 rows: a dropped + a duplicated row hide in the count check


def test_cli_exit_codes(tmp_path):
    db, pq = build(tmp_path / "bad")
    args = ["--source-db", str(db), "--source-query", "SELECT * FROM orders", "--target-parquet", str(pq),
            "--keys", "order_id", "--measures", "amount", "--report", str(tmp_path / "r.json")]
    assert cli_main(args) == 1
    assert (tmp_path / "r.json").exists()
    db2, pq2 = build(tmp_path / "good", inject_defects=False)
    args[1], args[5] = str(db2), str(pq2)
    assert cli_main(args) == 0


def test_sql_templates_run_on_sqlite(tmp_path):
    with sqlite3.connect(tmp_path / "t.db") as conn:
        conn.execute("CREATE TABLE s (id INT, amt REAL)")
        conn.execute("CREATE TABLE t (id INT, amt REAL)")
        conn.executemany("INSERT INTO s VALUES (?, ?)", [(1, 1.0), (2, 2.0)])
        conn.executemany("INSERT INTO t VALUES (?, ?)", [(1, 1.0), (3, 3.0)])
        assert conn.execute(profile_sql("s", ["id"], ["amt"])).fetchone() == (2, 2, 3.0)
        rows = sorted(conn.execute(key_diff_sql("s", "t", ["id"])).fetchall())
        assert rows == [(2, "missing_in_target"), (3, "extra_in_target")]


def test_dag_file_is_valid_python():
    ast.parse((ROOT / "dags" / "orders_migration_recon.py").read_text())
