"""Idempotent streaming batch loader (Stage L3) from steam_unified.parquet to PostgreSQL RAW/ODS.

Design highlights:
- Reads Parquet row-group-by-row-group via pyarrow.parquet.ParquetFile.read_row_group()
  with bounded RAM usage (never loads the full file into memory).
- Loads raw.steam_unified (TEXT mirror), ods.games (typed catalog), and ods.reviews
  (typed reviews) using PostgreSQL COPY protocol via psycopg v3.
- Sanitizes NUL bytes (\\x00) in text fields before COPY and logs replacement counts.
- Tracks every batch in raw.load_batch (running / success / failed) with atomic commit/rollback.
- Supports --mode next (resume from last successful row_seq_to/rg_to) and --mode replay
  (safe transactional delete + reload for --batch-id or --rg-from/--rg-to).
"""

from __future__ import annotations

import argparse
import ctypes
import ctypes.wintypes
import os
import sys
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "steam_unified.parquet"

# Explicit ODS column lists matching sql/20_ods.sql exactly
ODS_GAME_COLS = [
    "row_seq",
    "appid",
    "name",
    "release_date",
    "required_age",
    "price",
    "dlc_count",
    "detailed_description",
    "about_the_game",
    "short_description",
    "reviews",
    "header_image",
    "website",
    "support_url",
    "support_email",
    "windows",
    "mac",
    "linux",
    "metacritic_score",
    "metacritic_url",
    "achievements",
    "recommendations",
    "notes",
    "supported_languages",
    "full_audio_languages",
    "packages",
    "developers",
    "publishers",
    "categories",
    "genres",
    "screenshots",
    "movies",
    "user_score",
    "score_rank",
    "positive",
    "negative",
    "estimated_owners",
    "average_playtime_forever",
    "average_playtime_2weeks",
    "median_playtime_forever",
    "median_playtime_2weeks",
    "discount",
    "peak_ccu",
    "tags",
    "pct_pos_total",
    "num_reviews_total",
    "pct_pos_recent",
    "num_reviews_recent",
    "event_ts",
]

ODS_REVIEW_COLS = [
    "row_seq",
    "recommendationid",
    "appid",
    "game",
    "author_steamid",
    "author_num_games_owned",
    "author_num_reviews",
    "author_playtime_forever",
    "author_playtime_last_two_weeks",
    "author_playtime_at_review",
    "author_last_played",
    "language",
    "review",
    "timestamp_created",
    "timestamp_updated",
    "voted_up",
    "votes_up",
    "votes_funny",
    "weighted_vote_score",
    "comment_count",
    "steam_purchase",
    "received_for_free",
    "written_during_early_access",
    "hidden_in_steam_china",
    "event_ts",
]


class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", ctypes.wintypes.DWORD),
        ("PageFaultCount", ctypes.wintypes.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def get_peak_rss_mb() -> float:
    """Return process PeakWorkingSetSize in MiB on Windows."""
    if sys.platform != "win32":
        return 0.0
    counters = _PROCESS_MEMORY_COUNTERS()
    counters.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = ctypes.wintypes.HANDLE
    kernel32.K32GetProcessMemoryInfo.argtypes = [
        ctypes.wintypes.HANDLE,
        ctypes.POINTER(_PROCESS_MEMORY_COUNTERS),
        ctypes.wintypes.DWORD,
    ]
    kernel32.K32GetProcessMemoryInfo.restype = ctypes.wintypes.BOOL
    handle = kernel32.GetCurrentProcess()
    if kernel32.K32GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
        return round(counters.PeakWorkingSetSize / (1024 * 1024), 2)
    return 0.0


def build_conninfo() -> str:
    """Build PostgreSQL connection string from .env / environment variables."""
    load_dotenv(PROJECT_ROOT / ".env")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5433")
    dbname = os.getenv("POSTGRES_DB", "steam_dwh")
    user = os.getenv("POSTGRES_LOADER_USER", "steam_loader")
    password = os.getenv("POSTGRES_LOADER_PASSWORD", "loader_dev_password")
    return f"host={host} port={port} dbname={dbname} user={user} password={password} options='-c timezone=UTC'"


def _sanitize_str(val: str, nul_counter: list[int]) -> str:
    if "\x00" in val:
        nul_counter[0] += val.count("\x00")
        return val.replace("\x00", "")
    return val


def _to_raw_text(val: Any, nul_counter: list[int]) -> str | None:
    if val is None:
        return None
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, str):
        return _sanitize_str(val, nul_counter)
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


def _to_ods_value(col_name: str, val: Any, nul_counter: list[int]) -> Any:
    if val is None:
        return None
    if isinstance(val, str):
        return _sanitize_str(val, nul_counter)
    if col_name == "price" and isinstance(val, float):
        return Decimal(f"{val:.2f}")
    return val


def _get_rg_seq_bounds(pf: pq.ParquetFile, rg_from: int, rg_to: int) -> tuple[int, int]:
    first_tbl = pf.read_row_group(rg_from, columns=["row_seq"])
    last_tbl = first_tbl if rg_to == rg_from else pf.read_row_group(rg_to, columns=["row_seq"])
    seq_from = int(pc.min(first_tbl["row_seq"]).as_py())
    seq_to = int(pc.max(last_tbl["row_seq"]).as_py())
    return seq_from, seq_to


def _copy_table_raw(
    cur: psycopg.Cursor[Any],
    tbl: pa.Table,
    parquet_cols: list[str],
    batch_id: int,
    source_file_label: str,
    nul_counter: list[int],
) -> None:
    col_sql = ", ".join(["load_id"] + parquet_cols + ["source_file"])
    copy_sql = f"COPY raw.steam_unified ({col_sql}) FROM STDIN"
    col_lists = [tbl.column(c).to_pylist() for c in parquet_cols]
    n_rows = tbl.num_rows
    n_cols = len(parquet_cols)

    with cur.copy(copy_sql) as copy:
        for i in range(n_rows):
            row = [batch_id]
            for c_idx in range(n_cols):
                row.append(_to_raw_text(col_lists[c_idx][i], nul_counter))
            row.append(source_file_label)
            copy.write_row(row)


def _copy_table_ods(
    cur: psycopg.Cursor[Any],
    table_name: str,
    ods_cols: list[str],
    tbl: pa.Table,
    batch_id: int,
    nul_counter: list[int],
) -> None:
    if tbl.num_rows == 0:
        return
    col_sql = ", ".join(ods_cols + ["load_id"])
    copy_sql = f"COPY {table_name} ({col_sql}) FROM STDIN"
    col_lists = [tbl.column(c).to_pylist() for c in ods_cols]
    n_rows = tbl.num_rows
    n_cols = len(ods_cols)

    with cur.copy(copy_sql) as copy:
        for i in range(n_rows):
            row = [_to_ods_value(ods_cols[c_idx], col_lists[c_idx][i], nul_counter) for c_idx in range(n_cols)]
            row.append(batch_id)
            copy.write_row(row)


def _get_next_rg_range(
    conn: psycopg.Connection[Any],
    pf: pq.ParquetFile,
    source_file_label: str,
    batch_size_rg: int,
) -> tuple[int, int] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT MAX(rg_to)
            FROM raw.load_batch
            WHERE status = 'success' AND source_file = %s
            """,
            (source_file_label,),
        )
        last_rg_to = cur.fetchone()[0]
    next_from = 0 if last_rg_to is None else int(last_rg_to) + 1
    if next_from >= pf.num_row_groups:
        return None
    next_to = min(next_from + batch_size_rg - 1, pf.num_row_groups - 1)
    return next_from, next_to


def _resolve_replay_range(
    conn: psycopg.Connection[Any],
    pf: pq.ParquetFile,
    batch_id: int | None,
    rg_from: int | None,
    rg_to: int | None,
) -> tuple[int, int]:
    if batch_id is not None:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT rg_from, rg_to FROM raw.load_batch WHERE batch_id = %s",
                (batch_id,),
            )
            row = cur.fetchone()
        if row is None:
            raise ValueError(f"batch_id={batch_id} not found in raw.load_batch")
        return int(row[0]), int(row[1])
    if rg_from is None or rg_to is None:
        raise ValueError("For --mode replay provide either --batch-id or both --rg-from and --rg-to")
    if rg_from < 0 or rg_to < rg_from or rg_to >= pf.num_row_groups:
        raise ValueError(f"Invalid row group range: [{rg_from}, {rg_to}] (file has {pf.num_row_groups} groups)")
    return rg_from, rg_to


def execute_batch(
    conn: psycopg.Connection[Any],
    pf: pq.ParquetFile,
    parquet_cols: list[str],
    source_file_label: str,
    rg_from: int,
    rg_to: int,
    is_replay: bool,
    simulate_error: bool = False,
) -> dict[str, Any]:
    """Load one contiguous range of Parquet row groups atomically into RAW and ODS."""
    seq_from, seq_to = _get_rg_seq_bounds(pf, rg_from, rg_to)
    t0 = time.perf_counter()

    # Step 1: Register batch as 'running' in its own committed transaction
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO raw.load_batch (
                source_file, rg_from, rg_to, row_seq_from, row_seq_to, status, is_replay
            )
            VALUES (%s, %s, %s, %s, %s, 'running', %s)
            RETURNING batch_id
            """,
            (source_file_label, rg_from, rg_to, seq_from, seq_to, is_replay),
        )
        batch_id = int(cur.fetchone()[0])
    conn.commit()

    rows_read = 0
    rows_games = 0
    rows_reviews = 0
    nul_counter_raw = [0]
    nul_counter_ods = [0]

    # Step 2: Atomic data load transaction
    try:
        with conn.cursor() as cur:
            if is_replay:
                cur.execute(
                    "DELETE FROM ods.reviews WHERE row_seq BETWEEN %s AND %s",
                    (seq_from, seq_to),
                )
                cur.execute(
                    "DELETE FROM ods.games WHERE row_seq BETWEEN %s AND %s",
                    (seq_from, seq_to),
                )
                cur.execute(
                    "DELETE FROM raw.steam_unified WHERE row_seq BETWEEN %s AND %s",
                    (seq_from, seq_to),
                )

            for rg_idx in range(rg_from, rg_to + 1):
                tbl = pf.read_row_group(rg_idx, columns=parquet_cols)
                rows_read += tbl.num_rows

                # Load RAW mirror (all 72 columns as TEXT + load_id + source_file)
                _copy_table_raw(cur, tbl, parquet_cols, batch_id, source_file_label, nul_counter_raw)

                # Route 'game' rows to ods.games (always before reviews)
                game_mask = pc.equal(tbl["record_type"], "game")
                game_tbl = tbl.filter(game_mask)
                if game_tbl.num_rows > 0:
                    _copy_table_ods(cur, "ods.games", ODS_GAME_COLS, game_tbl, batch_id, nul_counter_ods)
                    rows_games += game_tbl.num_rows
                del game_tbl, game_mask

                # Route 'review' rows to ods.reviews
                review_mask = pc.equal(tbl["record_type"], "review")
                review_tbl = tbl.filter(review_mask)
                if review_tbl.num_rows > 0:
                    _copy_table_ods(cur, "ods.reviews", ODS_REVIEW_COLS, review_tbl, batch_id, nul_counter_ods)
                    rows_reviews += review_tbl.num_rows
                del review_tbl, review_mask, tbl
                pa.default_memory_pool().release_unused()

            if simulate_error:
                raise RuntimeError("Simulated failure before commit (--simulate-error)")

            duration_sec = round(time.perf_counter() - t0, 3)
            cur.execute(
                """
                UPDATE raw.load_batch
                SET status = 'success',
                    finished_at = clock_timestamp(),
                    duration_sec = %s,
                    rows_read = %s,
                    rows_games = %s,
                    rows_reviews = %s,
                    nul_bytes_replaced = %s,
                    error_message = NULL
                WHERE batch_id = %s
                """,
                (duration_sec, rows_read, rows_games, rows_reviews, nul_counter_raw[0], batch_id),
            )
        conn.commit()

        rps = int(rows_read / duration_sec) if duration_sec > 0 else 0
        peak_rss_mb = get_peak_rss_mb()
        print(
            f"[OK] batch_id={batch_id} ({'REPLAY' if is_replay else 'LOAD'}) "
            f"rg=[{rg_from}..{rg_to}] row_seq=[{seq_from}..{seq_to}] "
            f"rows={rows_read:,} (games={rows_games:,}, reviews={rows_reviews:,}) "
            f"nul_replaced={nul_counter_raw[0]} time={duration_sec:.2f}s "
            f"rate={rps:,} rows/s peak_rss={peak_rss_mb} MiB"
        )
        return {
            "batch_id": batch_id,
            "status": "success",
            "is_replay": is_replay,
            "rg_from": rg_from,
            "rg_to": rg_to,
            "row_seq_from": seq_from,
            "row_seq_to": seq_to,
            "rows_read": rows_read,
            "rows_games": rows_games,
            "rows_reviews": rows_reviews,
            "nul_bytes_replaced": nul_counter_raw[0],
            "duration_sec": duration_sec,
            "rows_per_sec": rps,
            "peak_rss_mb": peak_rss_mb,
        }

    except Exception as exc:
        conn.rollback()
        duration_sec = round(time.perf_counter() - t0, 3)
        err_msg = f"{type(exc).__name__}: {exc}"
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE raw.load_batch
                SET status = 'failed',
                    finished_at = clock_timestamp(),
                    duration_sec = %s,
                    rows_read = %s,
                    rows_games = %s,
                    rows_reviews = %s,
                    nul_bytes_replaced = %s,
                    error_message = %s
                WHERE batch_id = %s
                """,
                (duration_sec, rows_read, rows_games, rows_reviews, nul_counter_raw[0], err_msg, batch_id),
            )
        conn.commit()
        print(
            f"[FAILED] batch_id={batch_id} rg=[{rg_from}..{rg_to}] "
            f"row_seq=[{seq_from}..{seq_to}] rolled back! Error: {err_msg}",
            file=sys.stderr,
        )
        raise


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Idempotent batch loader (L3) for Steam DWH RAW/ODS.")
    parser.add_argument("--parquet-path", type=Path, default=DEFAULT_PARQUET_PATH)
    parser.add_argument("--mode", choices=["next", "replay"], default="next")
    parser.add_argument("--batch-size-rg", type=int, default=1, help="Row groups per batch (1 RG = 100k rows)")
    parser.add_argument("--batch-rows", type=int, default=None, help="Approximate rows per batch (overrides --batch-size-rg)")
    parser.add_argument("--max-batches", type=int, default=1, help="Maximum batches to process in --mode next")
    parser.add_argument("--batch-id", type=int, default=None, help="Batch ID to replay (--mode replay)")
    parser.add_argument("--rg-from", type=int, default=None, help="Start row group for --mode replay")
    parser.add_argument("--rg-to", type=int, default=None, help="End row group for --mode replay")
    parser.add_argument("--simulate-error", action="store_true", help="Raise an error after COPY and before COMMIT to test rollback")
    parser.add_argument("--simulate-error-on-batch", type=int, default=None, help="Fail only on Nth batch of this invocation")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    parquet_path: Path = args.parquet_path.resolve()
    if not parquet_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {parquet_path}")

    batch_size_rg = args.batch_size_rg
    if args.batch_rows is not None:
        batch_size_rg = max(1, round(args.batch_rows / 100_000))
    if batch_size_rg < 1:
        raise ValueError("--batch-size-rg must be >= 1")

    try:
        source_file_label = parquet_path.relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        source_file_label = parquet_path.name

    pf = pq.ParquetFile(parquet_path)
    parquet_cols = [f.name for f in pf.schema_arrow]

    conninfo = build_conninfo()
    with psycopg.connect(conninfo, autocommit=False) as conn:
        if args.mode == "replay":
            rg_from, rg_to = _resolve_replay_range(conn, pf, args.batch_id, args.rg_from, args.rg_to)
            execute_batch(
                conn=conn,
                pf=pf,
                parquet_cols=parquet_cols,
                source_file_label=source_file_label,
                rg_from=rg_from,
                rg_to=rg_to,
                is_replay=True,
                simulate_error=args.simulate_error,
            )
            return

        for b_num in range(1, args.max_batches + 1):
            rng = _get_next_rg_range(conn, pf, source_file_label, batch_size_rg)
            if rng is None:
                print(f"No remaining row groups to load for {source_file_label}.")
                break
            sim_err = args.simulate_error or (args.simulate_error_on_batch == b_num)
            execute_batch(
                conn=conn,
                pf=pf,
                parquet_cols=parquet_cols,
                source_file_label=source_file_label,
                rg_from=rng[0],
                rg_to=rng[1],
                is_replay=False,
                simulate_error=sim_err,
            )


if __name__ == "__main__":
    main()
