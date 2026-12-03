"""Load datasets for reconciliation. Connection strings come from environment
variables (or an Airflow Connection), never from code."""

from __future__ import annotations

import os
import sqlite3

import pandas as pd


def from_sqlite(path: str, query: str) -> pd.DataFrame:
    with sqlite3.connect(path) as conn:
        return pd.read_sql_query(query, conn)


def from_sqlalchemy(env_var: str, query: str) -> pd.DataFrame:  # pragma: no cover - needs a live DB
    """e.g. RECON_SOURCE_URL=oracle+oracledb://user:***@host:1521/?service_name=ORCL"""
    from sqlalchemy import create_engine

    url = os.environ.get(env_var)
    if not url:
        raise RuntimeError(f"environment variable {env_var} is not set")
    with create_engine(url).connect() as conn:
        return pd.read_sql_query(query, conn)


def from_parquet(path: str, columns: list[str] | None = None) -> pd.DataFrame:
    return pd.read_parquet(path, columns=columns)
