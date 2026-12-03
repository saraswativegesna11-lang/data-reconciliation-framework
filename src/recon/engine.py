"""Reconcile a source dataset against a target dataset.

Checks (each returns pass/fail with details):
  * row_count        - counts match (within optional tolerance)
  * duplicate_keys   - business key is unique on each side
  * missing_in_target / extra_in_target - key-level completeness
  * null_counts      - per-column NULL counts match
  * column_totals    - SUM of numeric measures match (e.g. amounts)
  * row_hash         - for keys on both sides, compared columns are identical

Inputs are pandas DataFrames so the engine is independent of where data lives;
``connectors.py`` loads them from SQL databases or Parquet/Delta files. At very
large volumes the same checks are expressed as Spark/SQL aggregates (see
``sql_templates.py``) so only summaries move, not rows.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from decimal import Decimal

import pandas as pd


@dataclass
class ReconConfig:
    name: str
    keys: list[str]
    compare_columns: list[str] | None = None   # default: all shared non-key columns
    measures: list[str] = field(default_factory=list)
    count_tolerance_pct: float = 0.0
    amount_tolerance: float = 0.005            # absolute, per measure
    sample_size: int = 10


@dataclass
class CheckResult:
    check: str
    passed: bool
    details: dict


@dataclass
class ReconReport:
    name: str
    source_rows: int
    target_rows: int
    checks: list[CheckResult]

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    def failed_checks(self) -> list[str]:
        return [c.check for c in self.checks if not c.passed]

    def to_json(self) -> str:
        return json.dumps({**asdict(self), "passed": self.passed}, indent=2, default=str)


def _norm(v) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NA or v is pd.NaT:
        return "<null>"
    if isinstance(v, (float, Decimal)):
        return f"{Decimal(str(v)).normalize():f}"
    if isinstance(v, pd.Timestamp):
        return v.isoformat()
    return str(v).strip()


def _row_hashes(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    joined = df[cols].apply(lambda r: "||".join(_norm(v) for v in r), axis=1)
    return joined.map(lambda s: hashlib.sha256(s.encode()).hexdigest())


def _key_tuples(df: pd.DataFrame, keys: list[str]) -> pd.Series:
    return df[keys].apply(lambda r: tuple(_norm(v) for v in r), axis=1)


def reconcile(source: pd.DataFrame, target: pd.DataFrame, cfg: ReconConfig) -> ReconReport:
    missing_cols = [k for k in cfg.keys if k not in source.columns or k not in target.columns]
    if missing_cols:
        raise ValueError(f"key columns missing: {missing_cols}")

    checks: list[CheckResult] = []
    ns, nt = len(source), len(target)

    # 1. row counts
    diff_pct = 0.0 if ns == 0 and nt == 0 else abs(ns - nt) / max(ns, 1) * 100
    checks.append(CheckResult("row_count", diff_pct <= cfg.count_tolerance_pct,
                              {"source": ns, "target": nt, "diff_pct": round(diff_pct, 4)}))

    # 2. duplicate keys
    sk, tk = _key_tuples(source, cfg.keys), _key_tuples(target, cfg.keys)
    dup_s, dup_t = sk[sk.duplicated()].unique().tolist(), tk[tk.duplicated()].unique().tolist()
    checks.append(CheckResult("duplicate_keys", not dup_s and not dup_t,
                              {"source": len(dup_s), "target": len(dup_t),
                               "sample": [list(k) for k in (dup_s + dup_t)[: cfg.sample_size]]}))

    # 3. key completeness
    sset, tset = set(sk), set(tk)
    missing, extra = sorted(sset - tset), sorted(tset - sset)
    checks.append(CheckResult("missing_in_target", not missing,
                              {"count": len(missing), "sample": [list(k) for k in missing[: cfg.sample_size]]}))
    checks.append(CheckResult("extra_in_target", not extra,
                              {"count": len(extra), "sample": [list(k) for k in extra[: cfg.sample_size]]}))

    shared = [c for c in source.columns if c in target.columns]
    compare = cfg.compare_columns or [c for c in shared if c not in cfg.keys]

    # 4. null counts
    null_diff = {c: {"source": int(source[c].isna().sum()), "target": int(target[c].isna().sum())}
                 for c in compare if source[c].isna().sum() != target[c].isna().sum()}
    checks.append(CheckResult("null_counts", not null_diff, {"mismatched_columns": null_diff}))

    # 5. measure totals
    totals = {}
    for m in cfg.measures:
        s_sum = float(pd.to_numeric(source[m], errors="coerce").sum())
        t_sum = float(pd.to_numeric(target[m], errors="coerce").sum())
        totals[m] = {"source": round(s_sum, 4), "target": round(t_sum, 4), "diff": round(t_sum - s_sum, 4)}
    bad_totals = {m: v for m, v in totals.items() if abs(v["diff"]) > cfg.amount_tolerance}
    checks.append(CheckResult("column_totals", not bad_totals, {"totals": totals}))

    # 6. row-level hash comparison for matched keys
    s = source.assign(_k=sk.values, _h=_row_hashes(source, compare).values).drop_duplicates("_k")
    t = target.assign(_k=tk.values, _h=_row_hashes(target, compare).values).drop_duplicates("_k")
    merged = s[["_k", "_h"]].merge(t[["_k", "_h"]], on="_k", suffixes=("_s", "_t"))
    mism = merged[merged["_h_s"] != merged["_h_t"]]["_k"].tolist()
    checks.append(CheckResult("row_hash", not mism, {"compared": len(merged), "mismatched": len(mism),
                                                     "sample": [list(k) for k in mism[: cfg.sample_size]]}))
    return ReconReport(cfg.name, ns, nt, checks)
