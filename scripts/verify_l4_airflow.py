"""End-to-end verification suite for Stage L4 (Apache Airflow + PostgreSQL DWH).

Tests:
1. DAG import errors check (0 errors) and DAG visibility.
2. Web UI health check (http://localhost:8080/health).
3. Scenario 1: Two consecutive batch runs via Airflow CLI -> +200,000 rows, 0 dups.
4. Scenario 2: Replay run of the last batch -> unchanged counts, 0 dups, is_replay=true.
5. Scenario 3a: Simulated failure in load_raw_ods -> rollback, 'failed' in raw.load_batch,
   all downstream tasks marked upstream_failed.
6. Scenario 3b: Recovery run (--mode next) -> resumes exact same row group, +100,000 rows, 0 dups.
7. Scenario 3c: Simulated failure in transform_dds (on replay) -> load_raw_ods success,
   transform_dds failed, DM & verify tasks marked upstream_failed.
8. Pauses DAG again so it does not consume resources in the background.
9. Saves full results to docs/L4_airflow_metrics.json.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_METRICS_PATH = PROJECT_ROOT / "docs" / "L4_airflow_metrics.json"
DAG_ID = "steam_dwh_batch_pipeline"
COMPOSE_BASE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.airflow.yml"]


def _dwh_conninfo() -> str:
    load_dotenv(PROJECT_ROOT / ".env")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    dbname = os.getenv("POSTGRES_DB", "steam_dwh")
    user = os.getenv("POSTGRES_USER", "steam")
    password = os.getenv("POSTGRES_PASSWORD", "steam_dev_password")
    return f"host={host} port={port} dbname={dbname} user={user} password={password} options='-c timezone=UTC'"


def _airflow_exec(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    cmd = COMPOSE_BASE + ["exec", "-T", "airflow-scheduler", "airflow"] + args
    proc = subprocess.run(cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True, encoding="utf-8")
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Airflow command failed: {' '.join(args)}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def _wait_for_dag_run(run_id: str, timeout_sec: int = 240) -> tuple[str, float, dict[str, str]]:
    t0 = time.perf_counter()
    final_state = "unknown"
    while time.perf_counter() - t0 < timeout_sec:
        proc = _airflow_exec(["dags", "list-runs", "-d", DAG_ID, "-o", "json"])
        runs = json.loads(proc.stdout)
        match = next((r for r in runs if r.get("run_id") == run_id), None)
        if match and match.get("state") in ("success", "failed"):
            final_state = match["state"]
            break
        time.sleep(3)
    elapsed = round(time.perf_counter() - t0, 2)

    # Query task states via Airflow CLI (fallback to JSON)
    ti_proc = _airflow_exec(["tasks", "states-for-dag-run", DAG_ID, run_id, "-o", "json"])
    ti_rows = json.loads(ti_proc.stdout)
    task_states = {r["task_id"]: r["state"] for r in ti_rows}
    return final_state, elapsed, task_states


def _trigger_and_wait(run_id: str, conf: dict[str, Any]) -> dict[str, Any]:
    conf_str = json.dumps(conf)
    print(f"  Triggering {run_id} with conf={conf_str}...")
    _airflow_exec(["dags", "trigger", DAG_ID, "--run-id", run_id, "--conf", conf_str])
    state, elapsed, task_states = _wait_for_dag_run(run_id)
    print(f"  -> {run_id}: state={state} ({elapsed:.1f}s) tasks={task_states}")
    return {"run_id": run_id, "conf": conf, "state": state, "elapsed_sec": elapsed, "task_states": task_states}


def _db_snapshot(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM raw.steam_unified")
        raw_total, raw_distinct = cur.fetchone()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT appid) FROM ods.games")
        ods_g, ods_g_distinct = cur.fetchone()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM ods.reviews")
        ods_r, ods_r_distinct = cur.fetchone()
        cur.execute("SELECT MAX(batch_id), COUNT(*) FILTER (WHERE status='success'), COUNT(*) FILTER (WHERE status='failed') FROM raw.load_batch")
        max_bid, ok_cnt, fail_cnt = cur.fetchone()
    return {
        "raw_total": int(raw_total),
        "raw_distinct_row_seq": int(raw_distinct),
        "ods_games": int(ods_g),
        "ods_games_distinct_appid": int(ods_g_distinct),
        "ods_reviews": int(ods_r),
        "ods_reviews_distinct_row_seq": int(ods_r_distinct),
        "max_batch_id": int(max_bid) if max_bid is not None else 0,
        "load_batch_success_count": int(ok_cnt),
        "load_batch_failed_count": int(fail_cnt),
    }


def _fetch_recent_batches(conn: psycopg.Connection[Any], after_batch_id: int) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT batch_id, rg_from, rg_to, row_seq_from, row_seq_to, status,
                   is_replay, duration_sec, rows_read, rows_games, rows_reviews, error_message
            FROM raw.load_batch
            WHERE batch_id > %s
            ORDER BY batch_id
            """,
            (after_batch_id,),
        )
        rows = cur.fetchall()
    return [
        {
            "batch_id": int(r[0]),
            "rg_from": int(r[1]),
            "rg_to": int(r[2]),
            "row_seq_from": int(r[3]),
            "row_seq_to": int(r[4]),
            "status": r[5],
            "is_replay": bool(r[6]),
            "duration_sec": float(r[7]) if r[7] is not None else None,
            "rows_read": int(r[8]),
            "rows_games": int(r[9]),
            "rows_reviews": int(r[10]),
            "error_message": r[11],
        }
        for r in rows
    ]


def main() -> None:
    stamp = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M%S")
    port = os.getenv("AIRFLOW_WEBSERVER_PORT", "8080")
    health_url = f"http://localhost:{port}/health"

    print("[1/6] Checking DAG import errors & visibility...")
    err_proc = _airflow_exec(["dags", "list-import-errors", "-o", "json"])
    import_errors = json.loads(err_proc.stdout) if err_proc.stdout.strip() else []
    dags_proc = _airflow_exec(["dags", "list", "-o", "json"])
    dags_list = json.loads(dags_proc.stdout)
    dag_present = any(d.get("dag_id") == DAG_ID for d in dags_list)
    print(f"  Import errors: {len(import_errors)} | DAG visible: {dag_present}")

    print(f"[2/6] Checking Airflow Web UI health ({health_url})...")
    with urllib.request.urlopen(health_url, timeout=15) as resp:
        health_status_code = resp.status
        health_body = json.loads(resp.read().decode("utf-8"))
    print(f"  HTTP {health_status_code}: {health_body}")

    with psycopg.connect(_dwh_conninfo(), autocommit=True) as conn:
        baseline = _db_snapshot(conn)
        print(f"  DB baseline: {baseline}")

        # Unpause DAG for testing and wait if Airflow auto-fires one latest scheduled__ run
        _airflow_exec(["dags", "unpause", DAG_ID])
        try:
            print("\n[2b/6] Checking for auto-triggered scheduled run after unpause...")
            t_sched = time.perf_counter()
            while time.perf_counter() - t_sched < 60:
                p = _airflow_exec(["dags", "list-runs", "-d", DAG_ID, "-o", "json"])
                active = [r for r in json.loads(p.stdout) if r.get("state") in ("queued", "running")]
                if not active:
                    break
                print(f"  Waiting for active run(s): {[r['run_id'] for r in active]}")
                time.sleep(3)
            # Small grace wait so scheduler doesn't spawn a scheduled run mid-Scenario-1
            seq_baseline = _db_snapshot(conn)
            print(f"  DB baseline right before Scenario 1: {seq_baseline}")

            print("\n[3/6] Scenario 1: Two consecutive batch runs via Airflow...")
            run1 = _trigger_and_wait(f"l4_seq1_{stamp}", {"mode": "next", "batch_size_rg": 1})
            run2 = _trigger_and_wait(f"l4_seq2_{stamp}", {"mode": "next", "batch_size_rg": 1})
            snap_after_seq = _db_snapshot(conn)
            last_batch_id = snap_after_seq["max_batch_id"]
            print(f"  DB after 2 runs: {snap_after_seq}")

            print(f"\n[4/6] Scenario 2: Replay run of batch_id={last_batch_id}...")
            run_replay = _trigger_and_wait(
                f"l4_replay_{stamp}",
                {"mode": "replay", "batch_id": last_batch_id},
            )
            snap_after_replay = _db_snapshot(conn)
            print(f"  DB after replay: {snap_after_replay}")

            print("\n[5/6] Scenario 3a: Simulated failure in load_raw_ods...")
            run_fail_load = _trigger_and_wait(
                f"l4_fail_load_{stamp}",
                {"mode": "next", "batch_size_rg": 1, "simulate_error_step": "load_raw_ods"},
            )
            snap_after_fail_load = _db_snapshot(conn)
            print(f"  DB after failed load: {snap_after_fail_load}")

            print("\n[5b/6] Scenario 3b: Recovery run (--mode next)...")
            run_recover = _trigger_and_wait(
                f"l4_recover_{stamp}",
                {"mode": "next", "batch_size_rg": 1},
            )
            snap_after_recover = _db_snapshot(conn)
            recover_batch_id = snap_after_recover["max_batch_id"]
            print(f"  DB after recovery: {snap_after_recover}")

            print(f"\n[5c/6] Scenario 3c: Simulated failure in transform_dds (replay batch_id={recover_batch_id})...")
            run_fail_dds = _trigger_and_wait(
                f"l4_fail_dds_{stamp}",
                {"mode": "replay", "batch_id": recover_batch_id, "simulate_error_step": "transform_dds"},
            )
            snap_after_fail_dds = _db_snapshot(conn)
            print(f"  DB after failed transform_dds: {snap_after_fail_dds}")

            recent_batches = _fetch_recent_batches(conn, baseline["max_batch_id"])
        finally:
            print("\n[6/6] Pausing DAG again...")
            _airflow_exec(["dags", "pause", DAG_ID])

    downstream_all = ("transform_dds", "refresh_dm_reviews", "refresh_dm_market", "verify_batch_integrity")
    downstream_after_dds = ("refresh_dm_reviews", "refresh_dm_market", "verify_batch_integrity")

    # Find failed load_raw_ods batch and recovery batch to verify same rg range
    failed_b = next((b for b in recent_batches if b["status"] == "failed"), None)
    recover_b = next((b for b in recent_batches if failed_b and b["batch_id"] > failed_b["batch_id"] and b["status"] == "success" and not b["is_replay"]), None)

    checks = {
        "dag_zero_import_errors": len(import_errors) == 0,
        "dag_visible": dag_present,
        "webui_healthy": (
            health_status_code == 200
            and health_body.get("metadatabase", {}).get("status") == "healthy"
            and health_body.get("scheduler", {}).get("status") == "healthy"
        ),
        "scenario1_two_sequential_runs_success": (
            run1["state"] == "success"
            and run2["state"] == "success"
            and snap_after_seq["raw_total"] == seq_baseline["raw_total"] + 200_000
            and snap_after_seq["raw_distinct_row_seq"] == snap_after_seq["raw_total"]
            and snap_after_seq["ods_reviews"] == seq_baseline["ods_reviews"] + 200_000
            and snap_after_seq["ods_reviews_distinct_row_seq"] == snap_after_seq["ods_reviews"]
            and snap_after_seq["load_batch_success_count"] == seq_baseline["load_batch_success_count"] + 2
        ),
        "scenario2_replay_idempotent_zero_dups": (
            run_replay["state"] == "success"
            and snap_after_replay["raw_total"] == snap_after_seq["raw_total"]
            and snap_after_replay["raw_distinct_row_seq"] == snap_after_seq["raw_total"]
            and snap_after_replay["ods_reviews"] == snap_after_seq["ods_reviews"]
            and snap_after_replay["ods_reviews_distinct_row_seq"] == snap_after_seq["ods_reviews"]
            and any(b["is_replay"] and b["status"] == "success" for b in recent_batches)
        ),
        "scenario3a_load_failure_blocks_downstream_and_rolls_back": (
            run_fail_load["state"] == "failed"
            and run_fail_load["task_states"].get("load_raw_ods") == "failed"
            and all(run_fail_load["task_states"].get(t) == "upstream_failed" for t in downstream_all)
            and snap_after_fail_load["raw_total"] == snap_after_replay["raw_total"]
            and snap_after_fail_load["ods_reviews"] == snap_after_replay["ods_reviews"]
            and snap_after_fail_load["load_batch_failed_count"] == seq_baseline["load_batch_failed_count"] + 1
        ),
        "scenario3b_recovery_resumes_exact_same_rg": (
            run_recover["state"] == "success"
            and failed_b is not None
            and recover_b is not None
            and recover_b["rg_from"] == failed_b["rg_from"]
            and recover_b["rg_to"] == failed_b["rg_to"]
            and snap_after_recover["raw_total"] == snap_after_fail_load["raw_total"] + 100_000
            and snap_after_recover["raw_distinct_row_seq"] == snap_after_recover["raw_total"]
            and snap_after_recover["ods_reviews_distinct_row_seq"] == snap_after_recover["ods_reviews"]
        ),
        "scenario3c_dds_failure_blocks_dm_and_verify": (
            run_fail_dds["state"] == "failed"
            and run_fail_dds["task_states"].get("load_raw_ods") == "success"
            and run_fail_dds["task_states"].get("transform_dds") == "failed"
            and all(run_fail_dds["task_states"].get(t) == "upstream_failed" for t in downstream_after_dds)
            and snap_after_fail_dds["raw_total"] == snap_after_recover["raw_total"]
            and snap_after_fail_dds["raw_distinct_row_seq"] == snap_after_fail_dds["raw_total"]
        ),
    }

    metrics = {
        "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "dag_id": DAG_ID,
        "import_errors": import_errors,
        "health": {"http_status": health_status_code, "body": health_body},
        "db_baseline": seq_baseline,
        "runs": {
            "seq1": run1,
            "seq2": run2,
            "replay": run_replay,
            "fail_load_raw_ods": run_fail_load,
            "recover": run_recover,
            "fail_transform_dds": run_fail_dds,
        },
        "db_snapshots": {
            "after_seq": snap_after_seq,
            "after_replay": snap_after_replay,
            "after_fail_load": snap_after_fail_load,
            "after_recover": snap_after_recover,
            "after_fail_dds": snap_after_fail_dds,
        },
        "new_batch_log_rows": recent_batches,
        "checks": checks,
        "all_checks_passed": all(checks.values()),
    }

    OUTPUT_METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_METRICS_PATH.write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"\nSaved metrics to {OUTPUT_METRICS_PATH}")
    for k, v in checks.items():
        print(f"  {k}: {v}")
    print(f"ALL CHECKS PASSED: {metrics['all_checks_passed']}")
    if not metrics["all_checks_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
