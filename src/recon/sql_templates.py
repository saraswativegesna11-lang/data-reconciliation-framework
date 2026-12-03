"""Aggregate-only reconciliation SQL for very large tables (runs inside the
database / Databricks SQL so only summary rows leave the engine)."""


def profile_sql(table: str, keys: list[str], measures: list[str], where: str = "1=1") -> str:
    key_expr = ", ".join(keys)
    sums = ",\n  ".join(f"SUM({m}) AS sum_{m}" for m in measures) or "NULL AS no_measures"
    return (
        f"SELECT\n  COUNT(*) AS row_count,\n  COUNT(DISTINCT {key_expr}) AS distinct_keys,\n  {sums}\n"
        f"FROM {table}\nWHERE {where}"
    )


def key_diff_sql(source: str, target: str, keys: list[str]) -> str:
    on = " AND ".join(f"s.{k} = t.{k}" for k in keys)
    sel = ", ".join(f"COALESCE(s.{k}, t.{k}) AS {k}" for k in keys)
    return (
        f"SELECT {sel},\n  CASE WHEN t.{keys[0]} IS NULL THEN 'missing_in_target' ELSE 'extra_in_target' END AS issue\n"
        f"FROM {source} s FULL OUTER JOIN {target} t ON {on}\n"
        f"WHERE s.{keys[0]} IS NULL OR t.{keys[0]} IS NULL"
    )
