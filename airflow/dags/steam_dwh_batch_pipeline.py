"""Airflow DAG (Stage L4): Steam DWH batch pipeline RAW/ODS -> DDS -> DM.

Graph:
    check_dwh_and_source >> load_raw_ods >> transform_dds
        >> [refresh_dm_reviews, refresh_dm_market] >> verify_batch_integrity

Manual trigger parameters (dag_run.conf):
    - mode: "next" (default) | "replay"
    - batch_id: int (optional, required for replay by batch_id)
    - batch_size_rg: int (default 1 row group = 100,000 rows)
    - simulate_error_step: null | "load_raw_ods" | "transform_dds" | "refresh_dm"
    - snapshot_date: str "YYYY-MM-DD" (optional override for dm.refresh_market)
    - market_expected_games: int (optional override for dm.refresh_market)
"""

from __future__ import annotations

import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

SCRIPTS_DIR = Path("/opt/airflow/project/scripts")
SQL_TRANSFORMS_DIR = Path("/opt/airflow/project/sql/transforms")
PARQUET_PATH = Path("/opt/airflow/project/data/processed/steam_unified.parquet")

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import load_raw_ods as l3_loader  # noqa: E402

logger = logging.getLogger(__name__)


def _dwh_conninfo() -> str:
    host = os.getenv("DWH_HOST") or os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("DWH_PORT") or os.getenv("POSTGRES_PORT", "5432")
    dbname = os.getenv("DWH_DB") or os.getenv("POSTGRES_DB", "steam_dwh")
    user = os.getenv("DWH_USER") or os.getenv("POSTGRES_LOADER_USER", "steam_loader")
    password = os.getenv("DWH_PASSWORD") or os.getenv("POSTGRES_LOADER_PASSWORD", "loader_dev_password")
    return f"host={host} port={port} dbname={dbname} user={user} password={password} options='-c timezone=UTC'"


def _source_label() -> str:
    return "data/processed/steam_unified.parquet"


def _prepare_sql(sql_text: str) -> str:
    """Convert :batch_id style placeholders safely without touching PostgreSQL :: casts."""
    sql_text = re.sub(r"(?<!:):batch_id\b", "%(batch_id)s", sql_text)
    sql_text = re.sub(r"(?<!:):rg_from\b", "%(rg_from)s", sql_text)
    sql_text = re.sub(r"(?<!:):rg_to\b", "%(rg_to)s", sql_text)
    sql_text = re.sub(r"(?<!:):row_seq_from\b", "%(row_seq_from)s", sql_text)
    sql_text = re.sub(r"(?<!:):row_seq_to\b", "%(row_seq_to)s", sql_text)
    return sql_text


def _run_sql_folder(
    folder_name: str,
    pending_tag: str,
    batch_meta: dict[str, Any],
    fallback_check_sql: str,
) -> dict[str, Any]:
    target_dir = SQL_TRANSFORMS_DIR / folder_name
    sql_files = sorted(target_dir.glob("*.sql")) if target_dir.exists() else []

    with psycopg.connect(_dwh_conninfo(), autocommit=False) as conn:
        if not sql_files:
            with conn.cursor() as cur:
                cur.execute(fallback_check_sql)
                check_val = cur.fetchone()
            conn.commit()
            logger.info(
                "[%s] No *.sql files found in %s yet. Readiness check result=%s. "
                "Passing batch_id=%s downstream.",
                pending_tag,
                target_dir,
                check_val,
                batch_meta["batch_id"],
            )
            return {"status": "pending", "files_executed": 0, "check": str(check_val)}

        params = {
            "batch_id": int(batch_meta["batch_id"]),
            "rg_from": int(batch_meta["rg_from"]),
            "rg_to": int(batch_meta["rg_to"]),
            "row_seq_from": int(batch_meta["row_seq_from"]),
            "row_seq_to": int(batch_meta["row_seq_to"]),
        }
        executed = []
        with conn.cursor() as cur:
            for sql_file in sql_files:
                raw_sql = sql_file.read_text(encoding="utf-8")
                prepared = _prepare_sql(raw_sql)
                logger.info("Executing transform SQL: %s (batch_id=%s)", sql_file.name, params["batch_id"])
                if "%(" in prepared:
                    cur.execute(prepared, params)
                else:
                    cur.execute(prepared)
                executed.append(sql_file.name)
        conn.commit()
        logger.info("Executed %d SQL transform(s) in %s: %s", len(executed), folder_name, executed)
        return {"status": "executed", "files_executed": len(executed), "files": executed}


def task_check_dwh_and_source(**context: Any) -> bool:
    dag_run = context["dag_run"]
    ti = context["ti"]
    conf = dag_run.conf or {}

    mode = str(conf.get("mode", "next")).lower()
    if mode not in ("next", "replay"):
        raise AirflowFailException(f"Invalid mode={mode!r}; expected 'next' or 'replay'")
    batch_size_rg = int(conf.get("batch_size_rg", 1))
    if batch_size_rg < 1:
        raise AirflowFailException(f"batch_size_rg must be >= 1, got {batch_size_rg}")
    replay_batch_id = conf.get("batch_id")
    replay_rg_from = conf.get("rg_from")
    replay_rg_to = conf.get("rg_to")

    if not PARQUET_PATH.exists():
        raise FileNotFoundError(f"Unified Parquet file not found: {PARQUET_PATH}")

    pf = pq.ParquetFile(PARQUET_PATH)
    source_label = _source_label()

    with psycopg.connect(_dwh_conninfo(), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('raw.load_batch'), to_regclass('raw.steam_unified')")
            batch_tbl, raw_tbl = cur.fetchone()
            if batch_tbl is None or raw_tbl is None:
                raise RuntimeError(f"Required RAW tables missing: raw.load_batch={batch_tbl}, raw.steam_unified={raw_tbl}")

        if mode == "replay":
            rg_from, rg_to = l3_loader._resolve_replay_range(
                conn,
                pf,
                int(replay_batch_id) if replay_batch_id is not None else None,
                int(replay_rg_from) if replay_rg_from is not None else None,
                int(replay_rg_to) if replay_rg_to is not None else None,
            )
            plan = {
                "mode": "replay",
                "rg_from": rg_from,
                "rg_to": rg_to,
                "source_file": source_label,
                "replay_batch_id": int(replay_batch_id) if replay_batch_id is not None else None,
            }
            logger.info("Replay plan ready: %s", plan)
            ti.xcom_push(key="plan", value=plan)
            return True

        rng = l3_loader._get_next_rg_range(conn, pf, source_label, batch_size_rg)
        if rng is None:
            logger.info(
                "All %d row groups for %s are already loaded. Short-circuiting cleanly.",
                pf.num_row_groups,
                source_label,
            )
            return False

        plan = {
            "mode": "next",
            "rg_from": rng[0],
            "rg_to": rng[1],
            "source_file": source_label,
            "num_row_groups": pf.num_row_groups,
        }
        logger.info("Next batch plan ready: %s", plan)
        ti.xcom_push(key="plan", value=plan)
        return True


def task_load_raw_ods(**context: Any) -> dict[str, Any]:
    dag_run = context["dag_run"]
    ti = context["ti"]
    conf = dag_run.conf or {}
    plan = ti.xcom_pull(task_ids="check_dwh_and_source", key="plan")
    if not plan:
        raise AirflowFailException("Missing batch plan in XCom from check_dwh_and_source")

    simulate_error = conf.get("simulate_error_step") == "load_raw_ods"
    # Always use idempotent delete+reload on replay OR on task retry (try_number > 1)
    is_replay = (plan["mode"] == "replay") or (int(ti.try_number) > 1)

    pf = pq.ParquetFile(PARQUET_PATH)
    parquet_cols = [f.name for f in pf.schema_arrow]

    with psycopg.connect(_dwh_conninfo(), autocommit=False) as conn:
        try:
            result = l3_loader.execute_batch(
                conn=conn,
                pf=pf,
                parquet_cols=parquet_cols,
                source_file_label=plan["source_file"],
                rg_from=int(plan["rg_from"]),
                rg_to=int(plan["rg_to"]),
                is_replay=is_replay,
                simulate_error=simulate_error,
            )
        except RuntimeError as exc:
            if simulate_error:
                raise AirflowFailException(f"Simulated error in load_raw_ods: {exc}") from exc
            raise

    logger.info("load_raw_ods completed: %s", result)
    return {
        "batch_id": int(result["batch_id"]),
        "rg_from": int(result["rg_from"]),
        "rg_to": int(result["rg_to"]),
        "row_seq_from": int(result["row_seq_from"]),
        "row_seq_to": int(result["row_seq_to"]),
        "rows_read": int(result["rows_read"]),
        "rows_games": int(result["rows_games"]),
        "rows_reviews": int(result["rows_reviews"]),
        "duration_sec": float(result["duration_sec"]),
        "is_replay": bool(result["is_replay"]),
    }


def task_transform_dds(**context: Any) -> dict[str, Any]:
    conf = context["dag_run"].conf or {}
    batch_meta = context["ti"].xcom_pull(task_ids="load_raw_ods")
    if conf.get("simulate_error_step") == "transform_dds":
        raise AirflowFailException(
            f"Simulated failure in transform_dds for batch_id={batch_meta['batch_id']}"
        )

    return _run_sql_folder(
        folder_name="dds",
        pending_tag="PENDING N3",
        batch_meta=batch_meta,
        fallback_check_sql=(
            "SELECT (SELECT count(*) FROM ods.games), "
            "(SELECT count(*) FROM ods.reviews), "
            "(SELECT count(*) FROM dds.game)"
        ),
    )


def task_refresh_dm_reviews(**context: Any) -> dict[str, Any]:
    conf = context["dag_run"].conf or {}
    batch_meta = context["ti"].xcom_pull(task_ids="load_raw_ods")
    if conf.get("simulate_error_step") == "refresh_dm":
        raise AirflowFailException(
            f"Simulated failure in refresh_dm_reviews for batch_id={batch_meta['batch_id']}"
        )

    return _run_sql_folder(
        folder_name="dm_reviews",
        pending_tag="PENDING N4",
        batch_meta=batch_meta,
        fallback_check_sql="SELECT count(*) FROM dm.fact_review_daily",
    )


def task_refresh_dm_market(**context: Any) -> dict[str, Any]:
    conf = context["dag_run"].conf or {}
    batch_meta = context["ti"].xcom_pull(task_ids="load_raw_ods")
    if conf.get("simulate_error_step") == "refresh_dm":
        raise AirflowFailException(
            f"Simulated failure in refresh_dm_market for batch_id={batch_meta['batch_id']}"
        )

    target_dir = SQL_TRANSFORMS_DIR / "dm_market"
    sql_files = sorted(target_dir.glob("*.sql")) if target_dir.exists() else []
    if sql_files:
        return _run_sql_folder(
            folder_name="dm_market",
            pending_tag="MARKET SQL",
            batch_meta=batch_meta,
            fallback_check_sql="SELECT count(*) FROM dm.fact_market_snapshot",
        )

    snapshot_date = str(conf.get("snapshot_date") or os.getenv("MARKET_SNAPSHOT_DATE", "2025-03-10"))
    expected_games = int(conf.get("market_expected_games") or os.getenv("MARKET_EXPECTED_GAMES", "94948"))

    with psycopg.connect(_dwh_conninfo(), autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*)
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'dm' AND p.proname = 'refresh_market'
                """
            )
            has_fn = cur.fetchone()[0] > 0
            if not has_fn:
                raise AirflowFailException("Function dm.refresh_market() from sql/50_market.sql is missing")

            cur.execute("SELECT count(*) FROM dds.game WHERE is_catalog")
            dds_catalog_games = int(cur.fetchone()[0])

            if dds_catalog_games == 0:
                conn.commit()
                logger.info(
                    "[PENDING N3/MARKET] dds.game (is_catalog=true) is empty (0 rows). "
                    "sql/50_market.sql function dm.refresh_market() is installed and ready "
                    "(snapshot_date=%s, expected_games=%d).",
                    snapshot_date,
                    expected_games,
                )
                return {"status": "pending_dds", "dds_catalog_games": 0}

            if dds_catalog_games != expected_games:
                conn.commit()
                logger.warning(
                    "[PENDING N3/MARKET] DDS catalogue is partially populated: %d != expected %d. "
                    "Skipping dm.refresh_market() to avoid violating K4 integrity check.",
                    dds_catalog_games,
                    expected_games,
                )
                return {
                    "status": "pending_full_catalogue",
                    "dds_catalog_games": dds_catalog_games,
                    "expected_games": expected_games,
                }

            cur.execute(
                "SELECT dm.refresh_market(%s::date, %s::bigint)",
                (snapshot_date, expected_games),
            )
            refreshed = int(cur.fetchone()[0])
        conn.commit()
        logger.info(
            "dm.refresh_market(%s, %d) succeeded: %d games published.",
            snapshot_date,
            expected_games,
            refreshed,
        )
        return {"status": "refreshed", "games_published": refreshed, "snapshot_date": snapshot_date}


def task_verify_batch_integrity(**context: Any) -> dict[str, Any]:
    batch_meta = context["ti"].xcom_pull(task_ids="load_raw_ods")
    batch_id = int(batch_meta["batch_id"])
    seq_from = int(batch_meta["row_seq_from"])
    seq_to = int(batch_meta["row_seq_to"])

    with psycopg.connect(_dwh_conninfo(), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, rows_read, rows_games, rows_reviews, duration_sec FROM raw.load_batch WHERE batch_id = %s",
                (batch_id,),
            )
            row = cur.fetchone()
            if row is None or row[0] != "success":
                raise AirflowFailException(f"Batch {batch_id} in raw.load_batch is not 'success': {row}")

            cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM raw.steam_unified WHERE row_seq BETWEEN %s AND %s", (seq_from, seq_to))
            raw_cnt, raw_distinct = cur.fetchone()
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM ods.games WHERE row_seq BETWEEN %s AND %s", (seq_from, seq_to))
            ods_g_cnt, ods_g_distinct = cur.fetchone()
            cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM ods.reviews WHERE row_seq BETWEEN %s AND %s", (seq_from, seq_to))
            ods_r_cnt, ods_r_distinct = cur.fetchone()

            cur.execute("SELECT COUNT(*) FROM raw.steam_unified")
            total_raw = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM ods.games")
            total_games = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM ods.reviews")
            total_reviews = int(cur.fetchone()[0])

    errors = []
    if int(raw_cnt) != int(batch_meta["rows_read"]) or int(raw_cnt) != int(raw_distinct):
        errors.append(f"raw mismatch/dups: cnt={raw_cnt}, distinct={raw_distinct}, expected={batch_meta['rows_read']}")
    if int(ods_g_cnt) != int(batch_meta["rows_games"]) or int(ods_g_cnt) != int(ods_g_distinct):
        errors.append(f"ods.games mismatch/dups: cnt={ods_g_cnt}, distinct={ods_g_distinct}, expected={batch_meta['rows_games']}")
    if int(ods_r_cnt) != int(batch_meta["rows_reviews"]) or int(ods_r_cnt) != int(ods_r_distinct):
        errors.append(f"ods.reviews mismatch/dups: cnt={ods_r_cnt}, distinct={ods_r_distinct}, expected={batch_meta['rows_reviews']}")
    if errors:
        raise AirflowFailException("; ".join(errors))

    summary = {
        "batch_id": batch_id,
        "status": "verified",
        "batch_rows_raw": int(raw_cnt),
        "batch_rows_games": int(ods_g_cnt),
        "batch_rows_reviews": int(ods_r_cnt),
        "duration_sec": float(row[4]) if row[4] is not None else 0.0,
        "total_raw": total_raw,
        "total_ods_games": total_games,
        "total_ods_reviews": total_reviews,
    }
    logger.info("Batch integrity VERIFIED: %s", summary)
    return summary


_schedule_raw = os.getenv("AIRFLOW_DWH_SCHEDULE", "*/15 * * * *").strip()
_schedule: str | None = None if _schedule_raw.lower() in ("", "none", "null") else _schedule_raw

default_args = {
    "owner": "lev",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "trigger_rule": "all_success",
}

with DAG(
    dag_id="steam_dwh_batch_pipeline",
    description="Batch ETL pipeline: steam_unified.parquet -> RAW/ODS -> DDS -> DM (Steam DWH)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=_schedule,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["steam-dwh", "l4", "etl"],
    params={
        "mode": "next",
        "batch_id": None,
        "batch_size_rg": 1,
        "simulate_error_step": None,
    },
) as dag:
    check_dwh_and_source = ShortCircuitOperator(
        task_id="check_dwh_and_source",
        python_callable=task_check_dwh_and_source,
    )

    load_raw_ods = PythonOperator(
        task_id="load_raw_ods",
        python_callable=task_load_raw_ods,
    )

    transform_dds = PythonOperator(
        task_id="transform_dds",
        python_callable=task_transform_dds,
    )

    refresh_dm_reviews = PythonOperator(
        task_id="refresh_dm_reviews",
        python_callable=task_refresh_dm_reviews,
    )

    refresh_dm_market = PythonOperator(
        task_id="refresh_dm_market",
        python_callable=task_refresh_dm_market,
    )

    verify_batch_integrity = PythonOperator(
        task_id="verify_batch_integrity",
        python_callable=task_verify_batch_integrity,
    )

    check_dwh_and_source >> load_raw_ods >> transform_dds >> [refresh_dm_reviews, refresh_dm_market] >> verify_batch_integrity
