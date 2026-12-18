"""Automated Stage L3 trial load and verification suite for scripts/load_raw_ods.py.

Runs against the live PostgreSQL container (docker compose up -d):
1. Verifies RAW/ODS/batch_log schema & roles.
2. Loads 3 consecutive row groups (300,000 rows: 94,948 games + 205,052 reviews).
3. Tests replay (--mode replay --batch-id 2) for strict idempotency (0 duplicates).
4. Tests failure & recovery (--simulate-error on rg 3 -> rollback + 'failed' -> resume rg 3).
5. Verifies NUL-byte (\\x00) sanitization helper.
6. Saves all metrics to docs/L3_loader_metrics.json.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))
import load_raw_ods as loader  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOADER_SCRIPT = PROJECT_ROOT / "scripts" / "load_raw_ods.py"
OUTPUT_METRICS_PATH = PROJECT_ROOT / "docs" / "L3_loader_metrics.json"


def _run_loader(args: list[str], expect_ok: bool = True) -> dict[str, Any]:
    cmd = [sys.executable, "-u", str(LOADER_SCRIPT)] + args
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True, encoding="utf-8")
    elapsed = round(time.perf_counter() - t0, 3)
    if expect_ok and proc.returncode != 0:
        raise RuntimeError(
            f"Loader command failed unexpectedly: {' '.join(args)}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    if not expect_ok and proc.returncode == 0:
        raise RuntimeError(f"Loader command succeeded when failure was expected: {' '.join(args)}\nSTDOUT:\n{proc.stdout}")

    peak_rss_vals = [float(x) for x in re.findall(r"peak_rss=([0-9.]+)\s+MiB", proc.stdout)]
    return {
        "args": args,
        "returncode": proc.returncode,
        "wall_seconds": elapsed,
        "stdout": proc.stdout.strip(),
        "stderr": proc.stderr.strip(),
        "peak_rss_mb": max(peak_rss_vals) if peak_rss_vals else None,
    }


def _db_counts(conn: psycopg.Connection[Any]) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM raw.steam_unified")
        raw_total, raw_distinct = cur.fetchone()
        cur.execute("SELECT COUNT(*) FILTER (WHERE record_type='game'), COUNT(*) FILTER (WHERE record_type='review') FROM raw.steam_unified")
        raw_games, raw_reviews = cur.fetchone()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT appid) FROM ods.games")
        ods_games, ods_games_distinct = cur.fetchone()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT row_seq) FROM ods.reviews")
        ods_reviews, ods_reviews_distinct = cur.fetchone()
    return {
        "raw_total": int(raw_total),
        "raw_distinct_row_seq": int(raw_distinct),
        "raw_games": int(raw_games),
        "raw_reviews": int(raw_reviews),
        "ods_games": int(ods_games),
        "ods_games_distinct_appid": int(ods_games_distinct),
        "ods_reviews": int(ods_reviews),
        "ods_reviews_distinct_row_seq": int(ods_reviews_distinct),
    }


def _fetch_batch_log(conn: psycopg.Connection[Any]) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT batch_id, source_file, rg_from, rg_to, row_seq_from, row_seq_to,
                   status, is_replay, started_at, finished_at, duration_sec,
                   rows_read, rows_games, rows_reviews, nul_bytes_replaced, error_message
            FROM raw.load_batch
            ORDER BY batch_id
            """
        )
        rows = cur.fetchall()
    return [
        {
            "batch_id": int(r[0]),
            "source_file": r[1],
            "rg_from": int(r[2]),
            "rg_to": int(r[3]),
            "row_seq_from": int(r[4]),
            "row_seq_to": int(r[5]),
            "status": r[6],
            "is_replay": bool(r[7]),
            "started_at": r[8].isoformat() if r[8] else None,
            "finished_at": r[9].isoformat() if r[9] else None,
            "duration_sec": float(r[10]) if r[10] is not None else None,
            "rows_read": int(r[11]),
            "rows_games": int(r[12]),
            "rows_reviews": int(r[13]),
            "nul_bytes_replaced": int(r[14]),
            "error_message": r[15],
        }
        for r in rows
    ]


def _admin_conninfo() -> str:
    load_dotenv(PROJECT_ROOT / ".env")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    dbname = os.getenv("POSTGRES_DB", "steam_dwh")
    user = os.getenv("POSTGRES_USER", "steam")
    password = os.getenv("POSTGRES_PASSWORD", "steam_dev_password")
    return f"host={host} port={port} dbname={dbname} user={user} password={password} options='-c timezone=UTC'"


def main() -> None:
    # Reset trial tables with admin role (owner of sequence), then run loader strictly as steam_loader
    with psycopg.connect(_admin_conninfo(), autocommit=True) as admin_conn:
        with admin_conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE ods.reviews, ods.games, raw.steam_unified, raw.load_batch RESTART IDENTITY;")

    conninfo = loader.build_conninfo()
    with psycopg.connect(conninfo, autocommit=True) as conn:
        print("[0] Checking schema tables (loader connects as least-privilege steam_loader)...")
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_schema || '.' || table_name, COUNT(*)
                FROM information_schema.columns
                WHERE (table_schema = 'raw' AND table_name IN ('steam_unified', 'load_batch'))
                   OR (table_schema = 'ods' AND table_name IN ('games', 'reviews'))
                GROUP BY 1
                ORDER BY 1
                """
            )
            table_col_counts = {r[0]: int(r[1]) for r in cur.fetchall()}
            print("  Tables found:", table_col_counts)

            cur.execute(
                """
                SELECT table_schema, COUNT(*)
                FROM information_schema.tables
                WHERE table_schema IN ('raw', 'ods', 'dds', 'dm') AND table_type = 'BASE TABLE'
                GROUP BY 1
                ORDER BY 1
                """
            )
            schema_table_counts = {r[0]: int(r[1]) for r in cur.fetchall()}
            print("  Schema table counts:", schema_table_counts)

        # Test 1: Load 3 consecutive row groups (300,000 rows: rg 0 mixed + rg 1 + rg 2)
        print("\n[1] Loading 3 consecutive batches (--mode next --batch-size-rg 1 --max-batches 3)...")
        run_initial = _run_loader(["--mode", "next", "--batch-size-rg", "1", "--max-batches", "3"])
        print(run_initial["stdout"])
        counts_after_3 = _db_counts(conn)
        print("  Counts after 3 batches:", counts_after_3)

        # Test 2: Replay batch 2 (rg 1, row_seq 100,001..200,000)
        print("\n[2] Testing idempotent replay (--mode replay --batch-id 2)...")
        run_replay = _run_loader(["--mode", "replay", "--batch-id", "2"])
        print(run_replay["stdout"])
        counts_after_replay = _db_counts(conn)
        print("  Counts after replay:", counts_after_replay)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT load_id FROM raw.steam_unified WHERE row_seq BETWEEN 100001 AND 200000"
            )
            replayed_load_ids = [int(r[0]) for r in cur.fetchall()]
            cur.execute(
                "SELECT DISTINCT load_id FROM ods.reviews WHERE row_seq BETWEEN 100001 AND 200000"
            )
            replayed_ods_load_ids = [int(r[0]) for r in cur.fetchall()]

        # Test 3: Simulated failure on next batch (rg 3, row_seq 300,001..400,000)
        print("\n[3] Testing rollback on simulated failure (--mode next --simulate-error)...")
        run_fail = _run_loader(["--mode", "next", "--batch-size-rg", "1", "--simulate-error"], expect_ok=False)
        print("  Expected failure stderr:", run_fail["stderr"])
        counts_after_fail = _db_counts(conn)
        print("  Counts after failed batch (should match pre-failure):", counts_after_fail)

        # Test 4: Recovery (next run picks up rg 3 automatically)
        print("\n[4] Testing recovery (--mode next --batch-size-rg 1 --max-batches 1)...")
        run_recover = _run_loader(["--mode", "next", "--batch-size-rg", "1", "--max-batches", "1"])
        print(run_recover["stdout"])
        counts_after_recover = _db_counts(conn)
        print("  Counts after recovery:", counts_after_recover)

        # Check NUL byte sanitizer helper
        nul_counter = [0]
        sanitized = loader._sanitize_str("hello\x00world\x00!", nul_counter)
        nul_test_ok = (sanitized == "helloworld!" and nul_counter[0] == 2)

        # Fetch full batch log & compute throughput stats
        batch_log = _fetch_batch_log(conn)
        ok_batches = [b for b in batch_log if b["status"] == "success" and not b["is_replay"]]
        total_rows_loaded = sum(b["rows_read"] for b in ok_batches)
        total_sec_loaded = sum(b["duration_sec"] or 0.0 for b in ok_batches)
        avg_rps = int(total_rows_loaded / total_sec_loaded) if total_sec_loaded > 0 else 0

        # Check game/review isolation & bigints in ODS
        with conn.cursor() as cur:
            cur.execute("SELECT MIN(row_seq), MAX(row_seq) FROM ods.games")
            ods_g_range = cur.fetchone()
            cur.execute("SELECT MIN(row_seq), MAX(row_seq) FROM ods.reviews")
            ods_r_range = cur.fetchone()

        checks = {
            "batch_log_table_exists": "raw.load_batch" in table_col_counts,
            "raw_table_has_75_cols": table_col_counts.get("raw.steam_unified") == 75,
            "ods_games_has_51_cols": table_col_counts.get("ods.games") == 51,
            "ods_reviews_has_27_cols": table_col_counts.get("ods.reviews") == 27,
            "initial_3_batches_exact_300k": counts_after_3["raw_total"] == 300_000 and counts_after_3["raw_games"] == 94_948 and counts_after_3["raw_reviews"] == 205_052,
            "initial_ods_matches_raw": counts_after_3["ods_games"] == 94_948 and counts_after_3["ods_reviews"] == 205_052,
            "replay_no_duplicates_and_same_counts": (
                counts_after_replay == counts_after_3
                and counts_after_replay["raw_distinct_row_seq"] == 300_000
                and counts_after_replay["ods_reviews_distinct_row_seq"] == 205_052
                and replayed_load_ids == [4]
                and replayed_ods_load_ids == [4]
            ),
            "failure_rolled_back_atomically": (
                run_fail["returncode"] != 0
                and counts_after_fail == counts_after_3
                and any(b["batch_id"] == 5 and b["status"] == "failed" and b["error_message"] for b in batch_log)
            ),
            "recovery_resumed_rg3_and_reached_400k": (
                counts_after_recover["raw_total"] == 400_000
                and counts_after_recover["raw_distinct_row_seq"] == 400_000
                and counts_after_recover["ods_games"] == 94_948
                and counts_after_recover["ods_reviews"] == 305_052
                and counts_after_recover["ods_reviews_distinct_row_seq"] == 305_052
                and any(b["batch_id"] == 6 and b["status"] == "success" and b["rg_from"] == 3 and b["rg_to"] == 3 for b in batch_log)
            ),
            "ods_game_review_seq_ranges_valid": (
                ods_g_range == (1, 94_948) and ods_r_range == (94_949, 400_000)
            ),
            "nul_byte_sanitizer_unit_ok": nul_test_ok,
        }

        metrics = {
            "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "schema_table_counts": schema_table_counts,
            "target_table_column_counts": table_col_counts,
            "counts_after_3_batches": counts_after_3,
            "counts_after_replay": counts_after_replay,
            "counts_after_failed_batch": counts_after_fail,
            "counts_after_recovery": counts_after_recover,
            "performance": {
                "initial_3_batches_wall_sec": run_initial["wall_seconds"],
                "initial_3_batches_peak_rss_mb": run_initial["peak_rss_mb"],
                "replay_batch2_wall_sec": run_replay["wall_seconds"],
                "recovery_batch_wall_sec": run_recover["wall_seconds"],
                "recovery_batch_peak_rss_mb": run_recover["peak_rss_mb"],
                "total_rows_loaded_4_rg": total_rows_loaded,
                "total_db_duration_sec_4_rg": round(total_sec_loaded, 3),
                "avg_rows_per_sec": avg_rps,
                "max_peak_rss_mb": max(
                    x for x in [run_initial["peak_rss_mb"], run_replay["peak_rss_mb"], run_recover["peak_rss_mb"]] if x is not None
                ),
            },
            "batch_log": batch_log,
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
