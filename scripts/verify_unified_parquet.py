"""Verify data/processed/steam_unified.parquet and save metrics to docs/L2_verification_metrics.json."""

from __future__ import annotations

import ctypes
import ctypes.wintypes
import json
import time
import tracemalloc
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "steam_unified.parquet"
GAMES_FULL_PATH = PROJECT_ROOT / "data" / "raw" / "games" / "games_march2025_full.csv"
L1_METRICS_PATH = PROJECT_ROOT / "docs" / "L1_profile_metrics.json"
OUTPUT_METRICS_PATH = PROJECT_ROOT / "docs" / "L2_verification_metrics.json"
TMP_DIR = PROJECT_ROOT / "data" / ".duckdb_verify_tmp"


class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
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


def _get_process_memory_mb() -> tuple[float, float]:
    """Return (current_rss_mb, peak_rss_mb) on Windows via WinAPI."""
    counters = PROCESS_MEMORY_COUNTERS()
    counters.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.GetCurrentProcess.restype = ctypes.wintypes.HANDLE
    kernel32.K32GetProcessMemoryInfo.argtypes = [
        ctypes.wintypes.HANDLE,
        ctypes.POINTER(PROCESS_MEMORY_COUNTERS),
        ctypes.wintypes.DWORD,
    ]
    kernel32.K32GetProcessMemoryInfo.restype = ctypes.wintypes.BOOL
    handle = kernel32.GetCurrentProcess()
    if kernel32.K32GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb):
        return (
            round(counters.WorkingSetSize / (1024 * 1024), 2),
            round(counters.PeakWorkingSetSize / (1024 * 1024), 2),
        )
    return (0.0, 0.0)


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def run_streaming_batch_test(parquet_path: Path, batch_size: int = 200_000) -> dict[str, Any]:
    """Read the entire unified Parquet sequentially via ParquetFile.iter_batches."""
    print(f"Running PyArrow iter_batches(batch_size={batch_size}) streaming test...")
    tracemalloc.start()
    rss_before_mb, _ = _get_process_memory_mb()
    t0 = time.perf_counter()

    pf = pq.ParquetFile(parquet_path)
    batch_count = 0
    rows_read = 0
    max_batch_bytes = 0
    for batch in pf.iter_batches(batch_size=batch_size):
        batch_count += 1
        rows_read += batch.num_rows
        if batch.nbytes > max_batch_bytes:
            max_batch_bytes = batch.nbytes
        del batch
    del pf

    elapsed_s = time.perf_counter() - t0
    current_py_bytes, peak_py_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_after_mb, peak_rss_mb = _get_process_memory_mb()
    arrow_peak_mb = round(pa.default_memory_pool().max_memory() / (1024 * 1024), 2)
    pa.default_memory_pool().release_unused()

    # Also benchmark row-group-by-row-group reading (recommended for L3 memory stability)
    pf_rg = pq.ParquetFile(parquet_path)
    rg_t0 = time.perf_counter()
    rg_rows = 0
    rg_max_live = 0
    base_alloc = pa.default_memory_pool().bytes_allocated()
    for rg_idx in range(pf_rg.num_row_groups):
        tbl = pf_rg.read_row_group(rg_idx)
        rg_rows += tbl.num_rows
        live = pa.default_memory_pool().bytes_allocated() - base_alloc
        if live > rg_max_live:
            rg_max_live = live
        del tbl
    rg_elapsed_s = time.perf_counter() - rg_t0
    rg_after_live = pa.default_memory_pool().bytes_allocated() - base_alloc
    num_rg_for_bench = pf_rg.num_row_groups
    del pf_rg
    pa.default_memory_pool().release_unused()

    return {
        "batch_size": batch_size,
        "batch_count": batch_count,
        "rows_read": rows_read,
        "elapsed_seconds": round(elapsed_s, 3),
        "throughput_rows_per_sec": int(rows_read / elapsed_s) if elapsed_s > 0 else 0,
        "max_batch_arrow_nbytes_mb": round(max_batch_bytes / (1024 * 1024), 2),
        "arrow_pool_peak_mb": arrow_peak_mb,
        "tracemalloc_current_mb": round(current_py_bytes / (1024 * 1024), 2),
        "tracemalloc_peak_mb": round(peak_py_bytes / (1024 * 1024), 2),
        "process_rss_before_mb": rss_before_mb,
        "process_rss_after_mb": rss_after_mb,
        "process_peak_rss_mb": peak_rss_mb,
        "row_group_benchmark": {
            "num_row_groups": num_rg_for_bench,
            "rows_read": rg_rows,
            "elapsed_seconds": round(rg_elapsed_s, 3),
            "max_live_arrow_mb": round(rg_max_live / (1024 * 1024), 2),
            "after_loop_live_arrow_mb": round(max(0, rg_after_live) / (1024 * 1024), 2),
        },
    }


def main() -> None:
    if not PARQUET_PATH.exists():
        raise FileNotFoundError(f"Unified Parquet not found: {PARQUET_PATH}")

    pf = pq.ParquetFile(PARQUET_PATH)
    file_size_bytes = PARQUET_PATH.stat().st_size
    num_row_groups = pf.num_row_groups
    footer_num_rows = pf.metadata.num_rows
    arrow_schema = [(f.name, str(f.type)) for f in pf.schema_arrow]

    # Step 5 first (fresh process memory baseline before DuckDB starts)
    streaming_test = run_streaming_batch_test(PARQUET_PATH, batch_size=200_000)

    TMP_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("PRAGMA memory_limit='6GB';")
        con.execute("PRAGMA threads=2;")
        con.execute(f"PRAGMA temp_directory='{_sql_path(TMP_DIR)}';")
        con.execute("PRAGMA preserve_insertion_order=false;")

        pq_sql = f"read_parquet('{_sql_path(PARQUET_PATH)}')"
        games_sql = f"read_csv('{_sql_path(GAMES_FULL_PATH)}', auto_detect=true, sample_size=-1)"

        print("Checking row counts and record_type boundaries...")
        counts = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE record_type = 'game') AS game_rows,
                COUNT(*) FILTER (WHERE record_type = 'review') AS review_rows,
                COUNT(*) FILTER (WHERE record_type NOT IN ('game', 'review') OR record_type IS NULL) AS invalid_type_rows,
                MIN(row_seq) FILTER (WHERE record_type = 'game') AS game_seq_min,
                MAX(row_seq) FILTER (WHERE record_type = 'game') AS game_seq_max,
                MIN(row_seq) FILTER (WHERE record_type = 'review') AS review_seq_min,
                MAX(row_seq) FILTER (WHERE record_type = 'review') AS review_seq_max,
                MIN(row_seq) AS all_seq_min,
                MAX(row_seq) AS all_seq_max,
                COUNT(DISTINCT row_seq) AS distinct_seq_cnt
            FROM {pq_sql}
            """
        ).fetchone()

        total_rows = int(counts[0])
        game_rows = int(counts[1])
        review_rows = int(counts[2])
        invalid_type_rows = int(counts[3])
        game_seq_min, game_seq_max = int(counts[4]), int(counts[5])
        review_seq_min, review_seq_max = int(counts[6]), int(counts[7])
        all_seq_min, all_seq_max = int(counts[8]), int(counts[9])
        distinct_seq_cnt = int(counts[10])

        print("Checking monotonic order of row_seq, appid (games), and timestamp_created (reviews)...")
        seq_gaps = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT
                    row_seq,
                    LAG(row_seq) OVER (ORDER BY row_seq) AS prev_seq
                FROM {pq_sql}
            ) t
            WHERE prev_seq IS NOT NULL AND row_seq != prev_seq + 1
            """
        ).fetchone()[0]

        game_order_violations = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT
                    appid,
                    LAG(appid) OVER (ORDER BY row_seq) AS prev_appid
                FROM {pq_sql}
                WHERE record_type = 'game'
            ) t
            WHERE prev_appid IS NOT NULL AND appid < prev_appid
            """
        ).fetchone()[0]

        review_ts_violations = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT
                    timestamp_created,
                    LAG(timestamp_created) OVER (ORDER BY row_seq) AS prev_ts
                FROM {pq_sql}
                WHERE record_type = 'review'
            ) t
            WHERE prev_ts IS NOT NULL AND timestamp_created < prev_ts
            """
        ).fetchone()[0]

        print("Checking sparse NULL isolation (no game card duplication)...")
        isolation = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE record_type = 'review' AND name IS NOT NULL) AS rev_name_non_null,
                COUNT(*) FILTER (WHERE record_type = 'review' AND release_date IS NOT NULL) AS rev_reldate_non_null,
                COUNT(*) FILTER (WHERE record_type = 'review' AND price IS NOT NULL) AS rev_price_non_null,
                COUNT(*) FILTER (WHERE record_type = 'review' AND genres IS NOT NULL) AS rev_genres_non_null,
                COUNT(*) FILTER (WHERE record_type = 'game' AND recommendationid IS NOT NULL) AS game_recid_non_null,
                COUNT(*) FILTER (WHERE record_type = 'game' AND review IS NOT NULL) AS game_review_non_null,
                COUNT(*) FILTER (WHERE record_type = 'game' AND voted_up IS NOT NULL) AS game_votedup_non_null
            FROM {pq_sql}
            """
        ).fetchone()

        print("Checking representativeness vs L1 metrics...")
        rep_basic = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE voted_up = true) AS pos_cnt,
                COUNT(*) FILTER (WHERE voted_up = false) AS neg_cnt,
                COUNT(DISTINCT recommendationid) AS distinct_rec_ids,
                MAX(LENGTH(review)) AS max_review_len,
                COUNT(*) FILTER (WHERE LENGTH(review) > 50000) AS reviews_gt_50k_chars,
                COUNT(*) FILTER (WHERE steam_purchase = true) AS steam_purchase_cnt
            FROM {pq_sql}
            WHERE record_type = 'review'
            """
        ).fetchone()

        yearly_rows = con.execute(
            f"""
            SELECT
                EXTRACT(YEAR FROM timestamp_created)::INTEGER AS yr,
                COUNT(*) AS cnt,
                COUNT(*) FILTER (WHERE voted_up = true) AS pos_cnt
            FROM {pq_sql}
            WHERE record_type = 'review'
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()

        top5_langs = con.execute(
            f"""
            SELECT
                language,
                COUNT(*) AS cnt,
                COUNT(*) FILTER (WHERE voted_up = true) AS pos_cnt
            FROM {pq_sql}
            WHERE record_type = 'review'
            GROUP BY language
            ORDER BY cnt DESC
            LIMIT 5
            """
        ).fetchall()

        orphan_stats = con.execute(
            f"""
            WITH cat AS (
                SELECT DISTINCT CAST(appid AS INTEGER) AS appid
                FROM {games_sql}
            ),
            rev_apps AS (
                SELECT appid, COUNT(*) AS cnt
                FROM {pq_sql}
                WHERE record_type = 'review'
                GROUP BY appid
            )
            SELECT
                SUM(r.cnt) FILTER (WHERE c.appid IS NOT NULL) AS matched_reviews,
                SUM(r.cnt) FILTER (WHERE c.appid IS NULL) AS orphan_reviews,
                COUNT(*) FILTER (WHERE c.appid IS NOT NULL) AS matched_appids,
                COUNT(*) FILTER (WHERE c.appid IS NULL) AS orphan_appids
            FROM rev_apps r
            LEFT JOIN cat c ON r.appid = c.appid
            """
        ).fetchone()

        l1_metrics = {}
        if L1_METRICS_PATH.exists():
            l1_metrics = json.loads(L1_METRICS_PATH.read_text(encoding="utf-8"))

        l1_rev = l1_metrics.get("reviews", {})
        l1_cc_full = l1_metrics.get("cross_check", {}).get("full", {})

        l1_yearly_map = {
            x["year"]: x for x in l1_rev.get("dates", {}).get("yearly_distribution", [])
        }
        l1_lang_map = {
            x["language"]: x for x in l1_rev.get("languages", {}).get("top_10", [])
        }

        yearly_comparison = [
            {
                "year": int(r[0]),
                "l2_count": int(r[1]),
                "l2_pct": round((int(r[1]) / review_rows) * 100, 3),
                "l1_pct": l1_yearly_map.get(int(r[0]), {}).get("pct"),
                "l2_positive_pct": round((int(r[2]) / int(r[1])) * 100, 2) if r[1] else 0.0,
                "l1_positive_pct": l1_yearly_map.get(int(r[0]), {}).get("positive_pct"),
            }
            for r in yearly_rows
        ]

        top5_lang_comparison = [
            {
                "language": r[0],
                "l2_count": int(r[1]),
                "l2_pct": round((int(r[1]) / review_rows) * 100, 2),
                "l1_pct": l1_lang_map.get(r[0], {}).get("pct"),
                "l2_positive_pct": round((int(r[2]) / int(r[1])) * 100, 2) if r[1] else 0.0,
            }
            for r in top5_langs
        ]

        checks = {
            "reviews_in_10m_20m_range": 10_000_000 <= review_rows <= 20_000_000,
            "game_count_matches_full_catalog": game_rows == 94_948,
            "invalid_record_type_zero": invalid_type_rows == 0,
            "games_strictly_first": (game_seq_min == 1 and game_seq_max == game_rows and review_seq_min == game_rows + 1 and review_seq_max == total_rows),
            "row_seq_contiguous_1_to_N": (all_seq_min == 1 and all_seq_max == total_rows and distinct_seq_cnt == total_rows and int(seq_gaps) == 0),
            "games_sorted_by_appid_asc": int(game_order_violations) == 0,
            "reviews_sorted_by_timestamp_created_asc": int(review_ts_violations) == 0,
            "review_catalog_fields_100pct_null": all(int(x) == 0 for x in isolation[:4]),
            "game_review_fields_100pct_null": all(int(x) == 0 for x in isolation[4:]),
            "streaming_read_row_count_matches": streaming_test["rows_read"] == total_rows,
        }

        distinct_rec_ids = int(rep_basic[2])
        duplicate_rec_ids = review_rows - distinct_rec_ids
        pos_cnt = int(rep_basic[0])
        orphan_reviews = int(orphan_stats[1])
        matched_reviews = int(orphan_stats[0])

        result = {
            "file_path": str(PARQUET_PATH.relative_to(PROJECT_ROOT)),
            "file_size_bytes": file_size_bytes,
            "file_size_gb": round(file_size_bytes / 1e9, 3),
            "file_size_gib": round(file_size_bytes / (1024**3), 3),
            "num_row_groups": num_row_groups,
            "column_count": len(arrow_schema),
            "schema": [{"name": n, "parquet_type": t} for n, t in arrow_schema],
            "counts": {
                "total_rows": total_rows,
                "footer_num_rows": footer_num_rows,
                "game_rows": game_rows,
                "review_rows": review_rows,
                "sampling_ratio_pct": round((review_rows / l1_rev.get("total_rows", 113_883_717)) * 100, 4),
            },
            "order_and_isolation": {
                "game_seq_range": [game_seq_min, game_seq_max],
                "review_seq_range": [review_seq_min, review_seq_max],
                "row_seq_gaps": int(seq_gaps),
                "game_appid_order_violations": int(game_order_violations),
                "review_timestamp_created_violations": int(review_ts_violations),
                "review_non_null_catalog_cols": {
                    "name": int(isolation[0]),
                    "release_date": int(isolation[1]),
                    "price": int(isolation[2]),
                    "genres": int(isolation[3]),
                },
                "game_non_null_review_cols": {
                    "recommendationid": int(isolation[4]),
                    "review": int(isolation[5]),
                    "voted_up": int(isolation[6]),
                },
            },
            "representativeness": {
                "positive_reviews": pos_cnt,
                "negative_reviews": int(rep_basic[1]),
                "l2_positive_pct": round((pos_cnt / review_rows) * 100, 2),
                "l1_positive_pct": l1_rev.get("sentiment_and_flags", {}).get("voted_up_positive_pct"),
                "l2_steam_purchase_pct": round((int(rep_basic[5]) / review_rows) * 100, 2),
                "l1_steam_purchase_pct": l1_rev.get("sentiment_and_flags", {}).get("steam_purchase_true_pct"),
                "distinct_recommendationid": distinct_rec_ids,
                "duplicate_recommendationid_count": duplicate_rec_ids,
                "max_review_length_chars": int(rep_basic[3]),
                "reviews_longer_than_50000_chars": int(rep_basic[4]),
                "matched_reviews_in_full_catalog": matched_reviews,
                "orphan_reviews": orphan_reviews,
                "l2_orphan_reviews_pct": round((orphan_reviews / review_rows) * 100, 2),
                "l1_orphan_reviews_pct": l1_cc_full.get("orphan_reviews_pct"),
                "matched_unique_appids": int(orphan_stats[2]),
                "orphan_unique_appids": int(orphan_stats[3]),
                "yearly_comparison": yearly_comparison,
                "top5_languages_comparison": top5_lang_comparison,
            },
            "streaming_batch_test": streaming_test,
            "checks": checks,
            "all_checks_passed": all(checks.values()),
        }

        OUTPUT_METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT_METRICS_PATH.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Saved verification metrics to {OUTPUT_METRICS_PATH}")
        print("Checks summary:")
        for k, v in checks.items():
            print(f"  {k}: {v}")
        print(f"ALL CHECKS PASSED: {result['all_checks_passed']}")
        if not result["all_checks_passed"]:
            raise SystemExit(1)
    finally:
        con.close()
        if TMP_DIR.exists():
            for f in TMP_DIR.glob("*"):
                try:
                    f.unlink()
                except OSError:
                    pass
            try:
                TMP_DIR.rmdir()
            except OSError:
                pass


if __name__ == "__main__":
    main()
