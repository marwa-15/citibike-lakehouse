"""Écriture des tables de restitution dans PostgreSQL (schéma "serving").

Superset et Grafana lisent ces petites tables agrégées, issues de la couche Gold.
"""
import math

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

PG = dict(host="postgres", port=5432, user="citibike", password="citibike", dbname="citibike")


def _pg_type(dtype):
    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(dtype):
        return "BIGINT"
    if pd.api.types.is_float_dtype(dtype):
        return "DOUBLE PRECISION"
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return "TIMESTAMP"
    return "TEXT"


def _clean(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if v is pd.NaT:
        return None
    if hasattr(v, "item"):          # types numpy -> types Python
        return v.item()
    return v


def write_table(pdf: pd.DataFrame, table: str, mode: str = "replace", comment: str = None):
    """mode = 'replace' (recrée la table) ou 'append' (ajoute des lignes)."""
    import datetime
    pdf = pdf.copy()
    for c in pdf.columns:            # dates Python -> vraies dates (sinon TEXT dans PostgreSQL)
        if pdf[c].dtype == object and pdf[c].map(
                lambda v: isinstance(v, datetime.date) or v is None).all() and pdf[c].notna().any():
            pdf[c] = pd.to_datetime(pdf[c])
    cols = ", ".join(f'"{c}" {_pg_type(t)}' for c, t in pdf.dtypes.items())
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS serving")
        if mode == "replace":
            cur.execute(f"DROP TABLE IF EXISTS serving.{table}")
        cur.execute(f"CREATE TABLE IF NOT EXISTS serving.{table} ({cols})")
        if comment:
            cur.execute(f"COMMENT ON TABLE serving.{table} IS %s", (comment,))
        rows = [tuple(_clean(v) for v in r) for r in pdf.itertuples(index=False, name=None)]
        if rows:
            col_list = ", ".join(f'"{c}"' for c in pdf.columns)
            execute_values(cur, f"INSERT INTO serving.{table} ({col_list}) VALUES %s", rows,
                           page_size=1000)
    print(f"serving.{table} : {len(pdf):,} lignes ({mode})")
