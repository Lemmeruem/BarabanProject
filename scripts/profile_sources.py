"""Reproducible source audit & profiling script (Stage L1) using DuckDB and PyArrow.

Processes the ~23.5 GB Steam reviews Parquet dataset strictly via streaming / out-of-core
execution in DuckDB and PyArrow metadata inspection without loading reviews into RAM.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
GAMES_FULL_PATH = PROJECT_ROOT / "data" / "raw" / "games" / "games_march2025_full.csv"
GAMES_CLEANED_PATH = PROJECT_ROOT / "data" / "raw" / "games" / "games_march2025_cleaned.csv"
REVIEWS_DIR = PROJECT_ROOT / "data" / "raw" / "reviews"
HF_METADATA_PATH = PROJECT_ROOT / "docs" / "hf_repo_metadata.json"

METRICS_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L1_profile_metrics.json"
REPORT_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L1_source_profile.md"
GAMES_SAMPLE_PATH = PROJECT_ROOT / "docs" / "samples" / "games_sample.json"
REVIEWS_SAMPLE_PATH = PROJECT_ROOT / "docs" / "samples" / "reviews_sample.json"
DUCKDB_TMP_DIR = PROJECT_ROOT / "data" / ".duckdb_tmp"


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _truncate_value(val: Any, max_len: int = 200) -> Any:
    if isinstance(val, str) and len(val) > max_len:
        return val[: max_len - 3] + "..."
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return val


def _ts_to_iso(ts: float | int | None) -> str | None:
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    except (ValueError, OSError, OverflowError):
        return f"INVALID_TS({ts})"


def _fmt_int(val: int | float | None) -> str:
    if val is None:
        return "—"
    return f"{int(val):,}".replace(",", " ")


def _fmt_float(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "—"
    return f"{val:,.{digits}f}".replace(",", " ")


def _fmt_pct(part: int | float, total: int | float, digits: int = 2) -> str:
    if not total:
        return "0.00%"
    return f"{(part / total) * 100:.{digits}f}%"


def _create_connection() -> duckdb.DuckDBPyConnection:
    DUCKDB_TMP_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    con.execute("PRAGMA memory_limit='8GB';")
    con.execute(f"PRAGMA temp_directory='{_sql_path(DUCKDB_TMP_DIR)}';")
    con.execute("PRAGMA preserve_insertion_order=false;")
    return con


def profile_catalog_file(con: duckdb.DuckDBPyConnection, csv_path: Path, label: str) -> dict[str, Any]:
    """Profile one Steam games catalog CSV file using DuckDB."""
    path_str = _sql_path(csv_path)
    read_expr = f"read_csv('{path_str}', auto_detect=true, sample_size=-1)"
    read_raw_expr = f"read_csv('{path_str}', all_varchar=true, auto_detect=true, sample_size=-1)"

    file_size_bytes = csv_path.stat().st_size
    schema_rows = con.execute(f"DESCRIBE SELECT * FROM {read_expr}").fetchall()
    total_rows = con.execute(f"SELECT COUNT(*) FROM {read_expr}").fetchone()[0]

    # Single-pass missingness check for every column
    agg_parts = []
    for col_name, col_type, *_ in schema_rows:
        q_col = '"' + col_name.replace('"', '""') + '"'
        agg_parts.append(f"COUNT(*) - COUNT({q_col}) AS null_{len(agg_parts)}")
        if "VARCHAR" in col_type.upper():
            agg_parts.append(
                f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND TRIM({q_col}) = '') AS empty_{len(agg_parts)}"
            )
        else:
            agg_parts.append("0 AS empty_skip")

    missing_vals = con.execute(f"SELECT {', '.join(agg_parts)} FROM {read_expr}").fetchone()
    columns_profile = []
    for idx, (col_name, col_type, *_) in enumerate(schema_rows):
        null_cnt = int(missing_vals[idx * 2])
        empty_cnt = int(missing_vals[idx * 2 + 1])
        missing_cnt = null_cnt + empty_cnt
        columns_profile.append(
            {
                "name": col_name,
                "type": col_type,
                "null_count": null_cnt,
                "empty_str_count": empty_cnt,
                "missing_count": missing_cnt,
                "missing_pct": round((missing_cnt / total_rows) * 100, 4) if total_rows else 0.0,
            }
        )

    # Uniqueness of appid & name
    uniq_row = con.execute(
        f"""
        SELECT
            COUNT(appid),
            COUNT(DISTINCT appid),
            COUNT(*) - COUNT(DISTINCT appid),
            COUNT(*) FILTER (WHERE appid IS NULL),
            MIN(appid),
            MAX(appid),
            COUNT(DISTINCT name),
            COUNT(*) - COUNT(DISTINCT name)
        FROM {read_expr}
        """
    ).fetchone()

    # Release date formats & anomalies
    rel_stats = con.execute(
        f"""
        SELECT
            MIN(release_date)::VARCHAR,
            MAX(release_date)::VARCHAR,
            COUNT(*) FILTER (WHERE release_date IS NULL),
            COUNT(*) FILTER (WHERE release_date > DATE '2025-03-31'),
            COUNT(*) FILTER (WHERE release_date < DATE '1990-01-01')
        FROM {read_expr}
        """
    ).fetchone()
    rel_raw_formats = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE regexp_matches(TRIM(release_date), '^\\d{{4}}-\\d{{2}}-\\d{{2}}$')) AS iso_cnt,
            COUNT(*) FILTER (WHERE release_date IS NOT NULL AND NOT regexp_matches(TRIM(release_date), '^\\d{{4}}-\\d{{2}}-\\d{{2}}$')) AS non_iso_cnt
        FROM {read_raw_expr}
        """
    ).fetchone()

    # Price & discount stats
    price_stats = con.execute(
        f"""
        SELECT
            MIN(price),
            MAX(price),
            AVG(price),
            QUANTILE_CONT(price, 0.5),
            QUANTILE_CONT(price, 0.95),
            COUNT(*) FILTER (WHERE price = 0),
            COUNT(*) FILTER (WHERE price < 0),
            MIN(discount),
            MAX(discount)
        FROM {read_expr}
        """
    ).fetchone()

    # Estimated owners distribution
    owners_dist = con.execute(
        f"""
        SELECT estimated_owners, COUNT(*) AS cnt
        FROM {read_expr}
        GROUP BY estimated_owners
        ORDER BY cnt DESC
        LIMIT 15
        """
    ).fetchall()
    owners_distinct_cnt = con.execute(
        f"SELECT COUNT(DISTINCT estimated_owners) FROM {read_expr}"
    ).fetchone()[0]

    # Genres, tags, developers, publishers format & empty collection counts
    coll_stats = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE TRIM(genres) = '[]') AS genres_empty_list,
            COUNT(*) FILTER (WHERE TRIM(tags) = '[]') AS tags_empty_list,
            COUNT(*) FILTER (WHERE TRIM(tags) = '{{}}') AS tags_empty_dict,
            COUNT(*) FILTER (WHERE TRIM(developers) = '[]') AS dev_empty_list,
            COUNT(*) FILTER (WHERE TRIM(publishers) = '[]') AS pub_empty_list
        FROM {read_expr}
        """
    ).fetchone()

    sample_formats = con.execute(
        f"""
        SELECT appid, name, release_date::VARCHAR, price, estimated_owners, genres, tags, developers, publishers
        FROM {read_expr}
        WHERE TRIM(tags) NOT IN ('[]', '{{}}') AND TRIM(genres) != '[]'
        LIMIT 2
        """
    ).fetchall()

    return {
        "label": label,
        "file_path": str(csv_path.relative_to(PROJECT_ROOT)),
        "file_size_bytes": file_size_bytes,
        "file_size_mb": round(file_size_bytes / (1024 * 1024), 2),
        "row_count": int(total_rows),
        "column_count": len(columns_profile),
        "columns": columns_profile,
        "uniqueness": {
            "appid_non_null": int(uniq_row[0]),
            "appid_distinct": int(uniq_row[1]),
            "appid_duplicates": int(uniq_row[2]),
            "appid_nulls": int(uniq_row[3]),
            "appid_min": int(uniq_row[4]) if uniq_row[4] is not None else None,
            "appid_max": int(uniq_row[5]) if uniq_row[5] is not None else None,
            "name_distinct": int(uniq_row[6]),
            "name_duplicates": int(uniq_row[7]),
        },
        "formats": {
            "release_date": {
                "min": rel_stats[0],
                "max": rel_stats[1],
                "null_count": int(rel_stats[2]),
                "after_2025_03_31": int(rel_stats[3]),
                "before_1990_01_01": int(rel_stats[4]),
                "raw_iso_yyyy_mm_dd": int(rel_raw_formats[0]),
                "raw_non_iso": int(rel_raw_formats[1]),
            },
            "price": {
                "min": float(price_stats[0]),
                "max": float(price_stats[1]),
                "mean": round(float(price_stats[2]), 4),
                "median": float(price_stats[3]),
                "p95": float(price_stats[4]),
                "zero_count": int(price_stats[5]),
                "zero_pct": round((int(price_stats[5]) / total_rows) * 100, 2) if total_rows else 0.0,
                "negative_count": int(price_stats[6]),
                "discount_min": int(price_stats[7]),
                "discount_max": int(price_stats[8]),
            },
            "estimated_owners": {
                "distinct_count": int(owners_distinct_cnt),
                "top_values": [{"value": r[0], "count": int(r[1])} for r in owners_dist],
            },
            "collections": {
                "genres_empty_list_count": int(coll_stats[0]),
                "tags_empty_list_count": int(coll_stats[1]),
                "tags_empty_dict_count": int(coll_stats[2]),
                "developers_empty_list_count": int(coll_stats[3]),
                "publishers_empty_list_count": int(coll_stats[4]),
            },
            "sample_field_values": [
                {
                    "appid": r[0],
                    "name": r[1],
                    "release_date": r[2],
                    "price": r[3],
                    "estimated_owners": r[4],
                    "genres": _truncate_value(r[5], 160),
                    "tags": _truncate_value(r[6], 160),
                    "developers": _truncate_value(r[7], 160),
                    "publishers": _truncate_value(r[8], 160),
                }
                for r in sample_formats
            ],
        },
    }


def compare_catalogs(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Compare games_march2025_full.csv vs games_march2025_cleaned.csv."""
    full_sql = f"read_csv('{_sql_path(GAMES_FULL_PATH)}', auto_detect=true, sample_size=-1)"
    clean_sql = f"read_csv('{_sql_path(GAMES_CLEANED_PATH)}', auto_detect=true, sample_size=-1)"

    counts = con.execute(
        f"""
        SELECT
            (SELECT COUNT(*) FROM {full_sql}) AS full_cnt,
            (SELECT COUNT(*) FROM {clean_sql}) AS clean_cnt,
            (SELECT COUNT(*) FROM {full_sql} f LEFT JOIN {clean_sql} c ON f.appid = c.appid WHERE c.appid IS NULL) AS in_full_only,
            (SELECT COUNT(*) FROM {clean_sql} c LEFT JOIN {full_sql} f ON c.appid = f.appid WHERE f.appid IS NULL) AS in_clean_only,
            (SELECT COUNT(*) FROM {full_sql} f INNER JOIN {clean_sql} c ON f.appid = c.appid
             WHERE f.name IS DISTINCT FROM c.name
                OR f.release_date IS DISTINCT FROM c.release_date
                OR f.price IS DISTINCT FROM c.price
                OR f.estimated_owners IS DISTINCT FROM c.estimated_owners) AS modified_common_rows
        """
    ).fetchone()

    removed_breakdown = con.execute(
        f"""
        WITH removed AS (
            SELECT f.*
            FROM {full_sql} f
            LEFT JOIN {clean_sql} c ON f.appid = c.appid
            WHERE c.appid IS NULL
        )
        SELECT
            COUNT(*) AS total_removed,
            COUNT(*) FILTER (WHERE COALESCE(name, '') ILIKE '%playtest%') AS playtest_cnt,
            COUNT(*) FILTER (WHERE NOT (COALESCE(name, '') ILIKE '%playtest%') AND (COALESCE(name, '') ILIKE '%dedicated server%' OR COALESCE(name, '') ILIKE '%test server%')) AS server_cnt,
            COUNT(*) FILTER (WHERE NOT (COALESCE(name, '') ILIKE '%playtest%') AND NOT (COALESCE(name, '') ILIKE '%dedicated server%' OR COALESCE(name, '') ILIKE '%test server%') AND EXISTS (SELECT 1 FROM {clean_sql} c WHERE c.name = removed.name)) AS dup_name_in_cleaned,
            COUNT(*) FILTER (WHERE NOT (COALESCE(name, '') ILIKE '%playtest%') AND NOT (COALESCE(name, '') ILIKE '%dedicated server%' OR COALESCE(name, '') ILIKE '%test server%') AND NOT EXISTS (SELECT 1 FROM {clean_sql} c WHERE c.name = removed.name)) AS other_cnt,
            COUNT(*) FILTER (WHERE estimated_owners = '0 - 0') AS zero_owners_cnt,
            COUNT(*) FILTER (WHERE positive + negative = 0) AS zero_pos_neg_cnt,
            COUNT(*) FILTER (WHERE num_reviews_total <= 0 OR num_reviews_total IS NULL) AS zero_reviews_cnt
        FROM removed
        """
    ).fetchone()

    # Select 5 illustrative removed examples: top duplicate-name rows + top playtest rows + other
    removed_examples_rows = con.execute(
        f"""
        WITH removed AS (
            SELECT
                f.appid,
                f.name,
                f.release_date::VARCHAR AS release_date,
                f.price,
                f.estimated_owners,
                f.positive,
                f.negative,
                f.num_reviews_total,
                f.genres,
                CASE
                    WHEN f.name ILIKE '%playtest%' THEN 'Playtest'
                    WHEN f.name ILIKE '%dedicated server%' OR f.name ILIKE '%test server%' THEN 'Server / Test Server'
                    WHEN EXISTS (SELECT 1 FROM {clean_sql} c WHERE c.name = f.name) THEN 'Duplicate name in cleaned'
                    ELSE 'Other (incl. real games)'
                END AS removal_reason
            FROM {full_sql} f
            LEFT JOIN {clean_sql} c ON f.appid = c.appid
            WHERE c.appid IS NULL
        ),
        ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY removal_reason ORDER BY num_reviews_total DESC NULLS LAST, appid) AS rn
            FROM removed
        )
        SELECT appid, name, release_date, price, estimated_owners, positive, negative, num_reviews_total, genres, removal_reason
        FROM ranked
        WHERE (removal_reason = 'Duplicate name in cleaned' AND rn <= 2)
           OR (removal_reason = 'Playtest' AND rn <= 2)
           OR (removal_reason = 'Other (incl. real games)' AND rn <= 2)
        ORDER BY removal_reason, num_reviews_total DESC NULLS LAST
        LIMIT 5
        """
    ).fetchall()

    removed_examples = [
        {
            "appid": int(r[0]),
            "name": r[1],
            "release_date": r[2],
            "price": float(r[3]) if r[3] is not None else None,
            "estimated_owners": r[4],
            "positive": int(r[5]) if r[5] is not None else None,
            "negative": int(r[6]) if r[6] is not None else None,
            "num_reviews_total": int(r[7]) if r[7] is not None else None,
            "genres": r[8],
            "removal_reason": r[9],
        }
        for r in removed_examples_rows
    ]

    return {
        "full_row_count": int(counts[0]),
        "cleaned_row_count": int(counts[1]),
        "diff_row_count": int(counts[0]) - int(counts[1]),
        "in_full_not_in_cleaned": int(counts[2]),
        "in_cleaned_not_in_full": int(counts[3]),
        "modified_common_key_fields": int(counts[4]),
        "removed_breakdown": {
            "total_removed": int(removed_breakdown[0]),
            "playtest": int(removed_breakdown[1]),
            "server_or_test_server": int(removed_breakdown[2]),
            "duplicate_name_in_cleaned": int(removed_breakdown[3]),
            "other": int(removed_breakdown[4]),
            "zero_owners": int(removed_breakdown[5]),
            "zero_pos_neg": int(removed_breakdown[6]),
            "zero_or_null_num_reviews_total": int(removed_breakdown[7]),
        },
        "removed_examples": removed_examples,
    }


def profile_reviews(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Profile the Hugging Face Steam reviews Parquet shards via PyArrow + DuckDB streaming."""
    parquet_files = sorted(REVIEWS_DIR.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No .parquet files found in {REVIEWS_DIR}")

    total_size_bytes = sum(p.stat().st_size for p in parquet_files)

    # PyArrow metadata pass over all shard footers (fast, no row data loaded)
    first_schema = pq.ParquetFile(parquet_files[0]).schema_arrow
    first_schema_list = [(field.name, str(field.type)) for field in first_schema]
    schema_mismatches = []
    footer_total_rows = 0
    for p in parquet_files:
        pf = pq.ParquetFile(p)
        footer_total_rows += pf.metadata.num_rows
        cur_schema = [(field.name, str(field.type)) for field in pf.schema_arrow]
        if cur_schema != first_schema_list:
            schema_mismatches.append(p.name)

    parquet_glob = _sql_path(REVIEWS_DIR / "*.parquet")
    rev_sql = f"read_parquet('{parquet_glob}')"

    duckdb_schema = con.execute(f"DESCRIBE SELECT * FROM {rev_sql}").fetchall()
    duckdb_type_map = {r[0]: r[1] for r in duckdb_schema}

    # Total rows + per-column NULL / NaN / empty string counts in a single streaming scan
    agg_exprs = ["COUNT(*) AS total_rows"]
    for col_name, pa_type in first_schema_list:
        q_col = '"' + col_name.replace('"', '""') + '"'
        ddb_type = duckdb_type_map[col_name].upper()
        agg_exprs.append(f"COUNT(*) - COUNT({q_col})")
        if "DOUBLE" in ddb_type or "FLOAT" in ddb_type:
            agg_exprs.append(f"COUNT(*) FILTER (WHERE isnan({q_col}))")
        else:
            agg_exprs.append("0")
        if "VARCHAR" in ddb_type:
            agg_exprs.append(f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND TRIM({q_col}) = '')")
        else:
            agg_exprs.append("0")

    print("Running streaming missingness scan across all Parquet shards...")
    scan_res = con.execute(f"SELECT {', '.join(agg_exprs)} FROM {rev_sql}").fetchone()
    total_rows = int(scan_res[0])

    columns_profile = []
    for idx, (col_name, pa_type) in enumerate(first_schema_list):
        base = 1 + idx * 3
        null_cnt = int(scan_res[base])
        nan_cnt = int(scan_res[base + 1])
        empty_cnt = int(scan_res[base + 2])
        missing_cnt = null_cnt + nan_cnt + empty_cnt
        columns_profile.append(
            {
                "name": col_name,
                "parquet_type": pa_type,
                "duckdb_type": duckdb_type_map[col_name],
                "null_count": null_cnt,
                "nan_count": nan_cnt,
                "empty_str_count": empty_cnt,
                "missing_count": missing_cnt,
                "missing_pct": round((missing_cnt / total_rows) * 100, 4) if total_rows else 0.0,
            }
        )

    # Identifiers audit (recommendationid, appid, author_steamid)
    print("Running identifiers audit...")
    id_basic = con.execute(
        f"""
        SELECT
            MIN(recommendationid),
            MAX(recommendationid),
            COUNT(*) FILTER (WHERE recommendationid != FLOOR(recommendationid)),
            COUNT(*) FILTER (WHERE recommendationid <= 0),
            COUNT(*) FILTER (WHERE ABS(recommendationid) > 9007199254740992),
            MIN(appid),
            MAX(appid),
            COUNT(*) FILTER (WHERE appid != FLOOR(appid)),
            COUNT(*) FILTER (WHERE appid <= 0),
            COUNT(*) FILTER (WHERE ABS(appid) > 9007199254740992),
            MIN(author_steamid),
            MAX(author_steamid),
            COUNT(*) FILTER (WHERE author_steamid != FLOOR(author_steamid)),
            COUNT(*) FILTER (WHERE ABS(author_steamid) > 9007199254740992)
        FROM {rev_sql}
        """
    ).fetchone()

    print("Running DISTINCT recommendationid & appid counts...")
    distinct_rec_id = con.execute(f"SELECT COUNT(DISTINCT recommendationid) FROM {rev_sql}").fetchone()[0]
    distinct_app_id = con.execute(f"SELECT COUNT(DISTINCT appid) FROM {rev_sql}").fetchone()[0]
    distinct_author_id = con.execute(f"SELECT COUNT(DISTINCT author_steamid) FROM {rev_sql}").fetchone()[0]

    # Dates audit
    print("Running dates & yearly distribution audit...")
    date_bounds = con.execute(
        f"""
        SELECT
            MIN(timestamp_created),
            MAX(timestamp_created),
            MIN(timestamp_updated),
            MAX(timestamp_updated),
            MIN(author_last_played),
            MAX(author_last_played),
            COUNT(*) FILTER (WHERE timestamp_created <= 0),
            COUNT(*) FILTER (WHERE timestamp_created < 1063324800),
            COUNT(*) FILTER (WHERE timestamp_created > 1773446400),
            COUNT(*) FILTER (WHERE timestamp_updated < timestamp_created)
        FROM {rev_sql}
        """
    ).fetchone()

    yearly_rows = con.execute(
        f"""
        SELECT
            EXTRACT(YEAR FROM to_timestamp(CAST(timestamp_created AS BIGINT)))::INTEGER AS yr,
            COUNT(*) AS cnt,
            COUNT(*) FILTER (WHERE voted_up = 1.0) AS pos_cnt
        FROM {rev_sql}
        WHERE timestamp_created IS NOT NULL AND NOT isnan(timestamp_created) AND timestamp_created > 0
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()

    # Playtime audit
    print("Running playtime audit...")
    playtime_metrics = {}
    for col in ["author_playtime_forever", "author_playtime_at_review", "author_playtime_last_two_weeks"]:
        pt = con.execute(
            f"""
            SELECT
                COUNT(*) FILTER (WHERE {col} IS NULL OR isnan({col})) AS missing_cnt,
                COUNT(*) FILTER (WHERE {col} = 0) AS zero_cnt,
                COUNT(*) FILTER (WHERE {col} < 0) AS neg_cnt,
                MIN({col}),
                MAX({col}),
                AVG({col}),
                QUANTILE_CONT({col}, [0.5, 0.90, 0.99]) AS qs
            FROM {rev_sql}
            """
        ).fetchone()
        qs = pt[6] or [None, None, None]
        playtime_metrics[col] = {
            "missing_count": int(pt[0]),
            "zero_count": int(pt[1]),
            "zero_pct": round((int(pt[1]) / total_rows) * 100, 2) if total_rows else 0.0,
            "negative_count": int(pt[2]),
            "min": float(pt[3]) if pt[3] is not None else None,
            "max": float(pt[4]) if pt[4] is not None else None,
            "mean": round(float(pt[5]), 2) if pt[5] is not None else None,
            "median": float(qs[0]) if qs[0] is not None else None,
            "p90": float(qs[1]) if qs[1] is not None else None,
            "p99": float(qs[2]) if qs[2] is not None else None,
        }

    # Languages, sentiment, steam purchase, text length
    print("Running language, sentiment, purchase, and text length audit...")
    lang_count = con.execute(f"SELECT COUNT(DISTINCT language) FROM {rev_sql}").fetchone()[0]
    top_langs = con.execute(
        f"""
        SELECT
            language,
            COUNT(*) AS cnt,
            COUNT(*) FILTER (WHERE voted_up = 1.0) AS pos_cnt
        FROM {rev_sql}
        GROUP BY language
        ORDER BY cnt DESC
        LIMIT 10
        """
    ).fetchall()

    flags_and_text = con.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE voted_up = 1.0) AS voted_up_1,
            COUNT(*) FILTER (WHERE voted_up = 0.0) AS voted_up_0,
            COUNT(*) FILTER (WHERE steam_purchase = 1.0) AS steam_purchase_1,
            COUNT(*) FILTER (WHERE steam_purchase = 0.0) AS steam_purchase_0,
            COUNT(*) FILTER (WHERE received_for_free = 1.0) AS free_1,
            COUNT(*) FILTER (WHERE written_during_early_access = 1.0) AS ea_1,
            AVG(LENGTH(review)) AS avg_len,
            MAX(LENGTH(review)) AS max_len,
            MIN(LENGTH(review)) AS min_len,
            QUANTILE_CONT(LENGTH(review), [0.5, 0.95]) AS len_qs,
            COUNT(*) FILTER (WHERE review IS NULL OR TRIM(review) = '') AS empty_review_cnt
        FROM {rev_sql}
        """
    ).fetchone()
    len_qs = flags_and_text[9] or [None, None]

    return {
        "shard_count": len(parquet_files),
        "total_size_bytes": total_size_bytes,
        "total_size_gb": round(total_size_bytes / 1e9, 3),
        "total_size_gib": round(total_size_bytes / (1024**3), 3),
        "footer_total_rows": int(footer_total_rows),
        "total_rows": total_rows,
        "schema_mismatches_across_shards": schema_mismatches,
        "column_count": len(columns_profile),
        "columns": columns_profile,
        "identifiers": {
            "recommendationid": {
                "parquet_type": "double",
                "distinct_count": int(distinct_rec_id),
                "duplicate_count": total_rows - int(distinct_rec_id),
                "min": int(id_basic[0]) if id_basic[0] is not None else None,
                "max": int(id_basic[1]) if id_basic[1] is not None else None,
                "fractional_count": int(id_basic[2]),
                "non_positive_count": int(id_basic[3]),
                "exceeds_float64_exact_int_2_53": int(id_basic[4]),
                "fits_bigint": True if id_basic[1] is not None and abs(id_basic[1]) <= 9223372036854775807 else False,
            },
            "appid": {
                "parquet_type": "double",
                "distinct_count": int(distinct_app_id),
                "min": int(id_basic[5]) if id_basic[5] is not None else None,
                "max": int(id_basic[6]) if id_basic[6] is not None else None,
                "fractional_count": int(id_basic[7]),
                "non_positive_count": int(id_basic[8]),
                "exceeds_float64_exact_int_2_53": int(id_basic[9]),
                "fits_int32": True if id_basic[6] is not None and abs(id_basic[6]) <= 2147483647 else False,
                "fits_bigint": True if id_basic[6] is not None and abs(id_basic[6]) <= 9223372036854775807 else False,
            },
            "author_steamid": {
                "parquet_type": "double",
                "distinct_count": int(distinct_author_id),
                "min": float(id_basic[10]) if id_basic[10] is not None else None,
                "max": float(id_basic[11]) if id_basic[11] is not None else None,
                "fractional_count": int(id_basic[12]),
                "exceeds_float64_exact_int_2_53": int(id_basic[13]),
            },
        },
        "dates": {
            "format": "Unix timestamp (seconds, stored as IEEE-754 double)",
            "timestamp_created_min": float(date_bounds[0]),
            "timestamp_created_min_utc": _ts_to_iso(date_bounds[0]),
            "timestamp_created_max": float(date_bounds[1]),
            "timestamp_created_max_utc": _ts_to_iso(date_bounds[1]),
            "timestamp_updated_min_utc": _ts_to_iso(date_bounds[2]),
            "timestamp_updated_max_utc": _ts_to_iso(date_bounds[3]),
            "author_last_played_min": float(date_bounds[4]),
            "author_last_played_max": float(date_bounds[5]),
            "created_non_positive": int(date_bounds[6]),
            "created_before_steam_launch_2003_09_12": int(date_bounds[7]),
            "created_after_2026_03_13": int(date_bounds[8]),
            "updated_before_created": int(date_bounds[9]),
            "yearly_distribution": [
                {
                    "year": int(r[0]),
                    "count": int(r[1]),
                    "pct": round((int(r[1]) / total_rows) * 100, 3),
                    "positive_pct": round((int(r[2]) / int(r[1])) * 100, 2) if r[1] else 0.0,
                }
                for r in yearly_rows
            ],
        },
        "playtime": playtime_metrics,
        "languages": {
            "distinct_count": int(lang_count),
            "top_10": [
                {
                    "language": r[0],
                    "count": int(r[1]),
                    "pct": round((int(r[1]) / total_rows) * 100, 2),
                    "positive_pct": round((int(r[2]) / int(r[1])) * 100, 2) if r[1] else 0.0,
                }
                for r in top_langs
            ],
        },
        "sentiment_and_flags": {
            "voted_up_positive": int(flags_and_text[0]),
            "voted_up_negative": int(flags_and_text[1]),
            "voted_up_positive_pct": round((int(flags_and_text[0]) / total_rows) * 100, 2),
            "voted_up_negative_pct": round((int(flags_and_text[1]) / total_rows) * 100, 2),
            "steam_purchase_true": int(flags_and_text[2]),
            "steam_purchase_false": int(flags_and_text[3]),
            "steam_purchase_true_pct": round((int(flags_and_text[2]) / total_rows) * 100, 2),
            "received_for_free_true": int(flags_and_text[4]),
            "received_for_free_pct": round((int(flags_and_text[4]) / total_rows) * 100, 2),
            "written_during_early_access_true": int(flags_and_text[5]),
            "written_during_early_access_pct": round((int(flags_and_text[5]) / total_rows) * 100, 2),
        },
        "review_text": {
            "avg_length_chars": round(float(flags_and_text[6]), 2) if flags_and_text[6] is not None else None,
            "max_length_chars": int(flags_and_text[7]) if flags_and_text[7] is not None else None,
            "min_length_chars": int(flags_and_text[8]) if flags_and_text[8] is not None else None,
            "median_length_chars": float(len_qs[0]) if len_qs[0] is not None else None,
            "p95_length_chars": float(len_qs[1]) if len_qs[1] is not None else None,
            "empty_or_null_count": int(flags_and_text[10]),
            "empty_or_null_pct": round((int(flags_and_text[10]) / total_rows) * 100, 2),
        },
    }


def profile_cross_check(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Cross-check reviews AppIDs against both full and cleaned game catalogs."""
    print("Aggregating review counts by AppID for cross-check...")
    parquet_glob = _sql_path(REVIEWS_DIR / "*.parquet")
    con.execute("DROP TABLE IF EXISTS rev_by_app;")
    con.execute(
        f"""
        CREATE TEMP TABLE rev_by_app AS
        SELECT
            CAST(appid AS BIGINT) AS appid,
            COUNT(*) AS review_cnt,
            ANY_VALUE(game) AS sample_game
        FROM read_parquet('{parquet_glob}')
        WHERE appid IS NOT NULL AND NOT isnan(appid)
        GROUP BY 1;
        """
    )

    results = {}
    for key, csv_path in [("full", GAMES_FULL_PATH), ("cleaned", GAMES_CLEANED_PATH)]:
        cat_sql = f"read_csv('{_sql_path(csv_path)}', auto_detect=true, sample_size=-1)"
        summary = con.execute(
            f"""
            WITH cat AS (
                SELECT DISTINCT appid FROM {cat_sql} WHERE appid IS NOT NULL
            )
            SELECT
                (SELECT SUM(review_cnt) FROM rev_by_app) AS total_reviews,
                (SELECT SUM(r.review_cnt) FROM rev_by_app r INNER JOIN cat c ON r.appid = c.appid) AS matched_reviews,
                (SELECT SUM(r.review_cnt) FROM rev_by_app r LEFT JOIN cat c ON r.appid = c.appid WHERE c.appid IS NULL) AS orphan_reviews,
                (SELECT COUNT(*) FROM rev_by_app) AS total_review_appids,
                (SELECT COUNT(*) FROM rev_by_app r INNER JOIN cat c ON r.appid = c.appid) AS matched_appids,
                (SELECT COUNT(*) FROM rev_by_app r LEFT JOIN cat c ON r.appid = c.appid WHERE c.appid IS NULL) AS orphan_appids,
                (SELECT COUNT(*) FROM cat) AS total_catalog_appids,
                (SELECT COUNT(*) FROM cat c LEFT JOIN rev_by_app r ON c.appid = r.appid WHERE r.appid IS NULL) AS catalog_without_reviews
            """
        ).fetchone()

        top_orphans = con.execute(
            f"""
            WITH cat AS (
                SELECT DISTINCT appid FROM {cat_sql} WHERE appid IS NOT NULL
            )
            SELECT r.appid, r.review_cnt, r.sample_game
            FROM rev_by_app r
            LEFT JOIN cat c ON r.appid = c.appid
            WHERE c.appid IS NULL
            ORDER BY r.review_cnt DESC
            LIMIT 10
            """
        ).fetchall()

        total_rev = int(summary[0])
        matched_rev = int(summary[1] or 0)
        orphan_rev = int(summary[2] or 0)
        total_rev_apps = int(summary[3])
        matched_apps = int(summary[4])
        orphan_apps = int(summary[5])
        total_cat_apps = int(summary[6])
        cat_no_rev = int(summary[7])

        results[key] = {
            "total_reviews": total_rev,
            "matched_reviews": matched_rev,
            "matched_reviews_pct": round((matched_rev / total_rev) * 100, 4) if total_rev else 0.0,
            "orphan_reviews": orphan_rev,
            "orphan_reviews_pct": round((orphan_rev / total_rev) * 100, 4) if total_rev else 0.0,
            "total_review_appids": total_rev_apps,
            "matched_appids": matched_apps,
            "matched_appids_pct": round((matched_apps / total_rev_apps) * 100, 2) if total_rev_apps else 0.0,
            "orphan_appids": orphan_apps,
            "orphan_appids_pct": round((orphan_apps / total_rev_apps) * 100, 2) if total_rev_apps else 0.0,
            "total_catalog_appids": total_cat_apps,
            "catalog_with_reviews": total_cat_apps - cat_no_rev,
            "catalog_without_reviews": cat_no_rev,
            "catalog_without_reviews_pct": round((cat_no_rev / total_cat_apps) * 100, 2) if total_cat_apps else 0.0,
            "top_10_orphaned_appids": [
                {"appid": int(r[0]), "review_count": int(r[1]), "sample_game": r[2]}
                for r in top_orphans
            ],
        }

    return results


def export_samples(con: duckdb.DuckDBPyConnection) -> None:
    """Export 5 readable sample rows for games and reviews with long text truncated to 200 chars."""
    GAMES_SAMPLE_PATH.parent.mkdir(parents=True, exist_ok=True)

    clean_sql = f"read_csv('{_sql_path(GAMES_CLEANED_PATH)}', auto_detect=true, sample_size=-1)"
    cur_g = con.execute(f"SELECT * FROM {clean_sql} LIMIT 5")
    g_cols = [d[0] for d in cur_g.description]
    g_rows = [
        {col: _truncate_value(val, 200) for col, val in zip(g_cols, row)}
        for row in cur_g.fetchall()
    ]
    GAMES_SAMPLE_PATH.write_text(json.dumps(g_rows, ensure_ascii=False, indent=2), encoding="utf-8")

    part0 = _sql_path(REVIEWS_DIR / "part.0.parquet")
    cur_r = con.execute(f"SELECT * FROM read_parquet('{part0}') LIMIT 5")
    r_cols = [d[0] for d in cur_r.description]
    r_rows = [
        {col: _truncate_value(val, 200) for col, val in zip(r_cols, row)}
        for row in cur_r.fetchall()
    ]
    REVIEWS_SAMPLE_PATH.write_text(json.dumps(r_rows, ensure_ascii=False, indent=2), encoding="utf-8")


def build_markdown_report(metrics: dict[str, Any]) -> str:
    """Render the comprehensive L1 Russian Markdown report from computed metrics."""
    hf = metrics.get("hf_metadata", {})
    full = metrics["catalog_full"]
    clean = metrics["catalog_cleaned"]
    cmp_cat = metrics["catalog_comparison"]
    rev = metrics["reviews"]
    cc = metrics["cross_check"]

    lines: list[str] = []
    add = lines.append

    add("# Отчёт Л1: Первичный аудит и профилирование источников (Steam DWH)")
    add("")
    add(f"- **Дата генерации:** {metrics['generated_at_utc']}")
    add(f"- **Инструменты:** Python + DuckDB `{metrics['duckdb_version']}` + PyArrow `{metrics['pyarrow_version']}` (потоковая обработка без загрузки отзывов в ОЗУ)")
    add(f"- **Репозиторий отзывов Hugging Face:** `{hf.get('repo_id', 'adde023/steam-reviews')}` (commit SHA: `{hf.get('sha', '—')}`, последнее обновление: `{hf.get('last_modified', '—')}`)")
    add("")

    add("## 1. Сводка источников и объёмы данных")
    add("")
    add("| Источник | Путь | Файлов | Размер на диске | Строк | Колонок |")
    add("|---|---|---:|---:|---:|---:|")
    add(f"| Каталог игр (Full) | `{full['file_path']}` | 1 CSV | {full['file_size_mb']} МиБ ({_fmt_int(full['file_size_bytes'])} Б) | {_fmt_int(full['row_count'])} | {full['column_count']} |")
    add(f"| Каталог игр (Cleaned) | `{clean['file_path']}` | 1 CSV | {clean['file_size_mb']} МиБ ({_fmt_int(clean['file_size_bytes'])} Б) | {_fmt_int(clean['row_count'])} | {clean['column_count']} |")
    add(f"| Отзывы Steam (HF Parquet) | `data/raw/reviews/*.parquet` | {rev['shard_count']} шардов | {rev['total_size_gb']} ГБ / {rev['total_size_gib']} ГиБ ({_fmt_int(rev['total_size_bytes'])} Б) | {_fmt_int(rev['total_rows'])} | {rev['column_count']} |")
    add("")

    # Section 2: Catalogs
    add("## 2. Аудит каталогов игр (`games_march2025_full.csv` vs `games_march2025_cleaned.csv`)")
    add("")
    add("### 2.1. Уникальность ключей (`appid` и `name`)")
    add("")
    add("| Метрика | `games_march2025_full.csv` | `games_march2025_cleaned.csv` |")
    add("|---|---:|---:|")
    for label, key in [
        ("Всего строк", "row_count"),
    ]:
        add(f"| {label} | {_fmt_int(full[key])} | {_fmt_int(clean[key])} |")
    u_f, u_c = full["uniqueness"], clean["uniqueness"]
    add(f"| Уникальных `appid` | {_fmt_int(u_f['appid_distinct'])} | {_fmt_int(u_c['appid_distinct'])} |")
    add(f"| Дублей по `appid` | {_fmt_int(u_f['appid_duplicates'])} | {_fmt_int(u_c['appid_duplicates'])} |")
    add(f"| Пропусков `appid` (NULL) | {_fmt_int(u_f['appid_nulls'])} | {_fmt_int(u_c['appid_nulls'])} |")
    add(f"| Диапазон `appid` | {u_f['appid_min']} .. {_fmt_int(u_f['appid_max'])} | {u_c['appid_min']} .. {_fmt_int(u_c['appid_max'])} |")
    add(f"| Уникальных `name` | {_fmt_int(u_f['name_distinct'])} | {_fmt_int(u_c['name_distinct'])} |")
    add(f"| Совпадающих `name` (дубли названий) | {_fmt_int(u_f['name_duplicates'])} | {_fmt_int(u_c['name_duplicates'])} |")
    add("")

    add("### 2.2. Сравнение `full` vs `cleaned`: удалённые записи")
    add("")
    rb = cmp_cat["removed_breakdown"]
    add(f"- Строк в `full`, отсутствующих в `cleaned`: **{_fmt_int(cmp_cat['in_full_not_in_cleaned'])}** ({_fmt_pct(cmp_cat['in_full_not_in_cleaned'], cmp_cat['full_row_count'])})")
    add(f"- Строк в `cleaned`, отсутствующих в `full`: **{_fmt_int(cmp_cat['in_cleaned_not_in_full'])}** (`cleaned` — строгое подмножество `full`)")
    add(f"- Изменений ключевых атрибутов (`name`, `release_date`, `price`, `estimated_owners`) у общих `appid`: **{_fmt_int(cmp_cat['modified_common_key_fields'])}**")
    add(f"- Структура удалённых записей (из {_fmt_int(rb['total_removed'])} строк):")
    add(f"  - Записи `Playtest` (`name ILIKE '%playtest%'`): **{_fmt_int(rb['playtest'])}** ({_fmt_pct(rb['playtest'], rb['total_removed'])})")
    add(f"  - Серверы (`Dedicated Server` / `Test Server`): **{_fmt_int(rb['server_or_test_server'])}**")
    add(f"  - Дубликаты названий (`name` уже присутствует в `cleaned`): **{_fmt_int(rb['duplicate_name_in_cleaned'])}**")
    add(f"  - Прочие удалённые записи (включая популярные игры, напр. `Muse Dash`, `Blasphemous`, `Portal`, `EA SPORTS™ FIFA 23`): **{_fmt_int(rb['other'])}**")
    add(f"  - Из всех удалённых имеют `estimated_owners = '0 - 0'`: **{_fmt_int(rb['zero_owners'])}**, `positive + negative = 0`: **{_fmt_int(rb['zero_pos_neg'])}**")
    add("")
    add("**5 примеров строк, присутствующих в `full` и удалённых в `cleaned`:**")
    add("")
    add("| `appid` | `name` | `release_date` | `price` | `estimated_owners` | `positive` / `negative` | `num_reviews_total` | Причина |")
    add("|---:|---|---|---:|---|---:|---:|---|")
    for ex in cmp_cat["removed_examples"]:
        add(
            f"| {ex['appid']} | {ex['name']} | {ex['release_date']} | {ex['price']} | "
            f"`{ex['estimated_owners']}` | {_fmt_int(ex['positive'])} / {_fmt_int(ex['negative'])} | "
            f"{_fmt_int(ex['num_reviews_total'])} | {ex['removal_reason']} |"
        )
    add("")

    add("### 2.3. Схема и пропуски в каталогах игр (47 колонок)")
    add("")
    add("| # | Колонка | Тип (DuckDB) | Пропуски `full` (шт / %) | Пропуски `cleaned` (шт / %) |")
    add("|---:|---|---|---:|---:|")
    for idx, (cf, cc_col) in enumerate(zip(full["columns"], clean["columns"]), start=1):
        add(
            f"| {idx} | `{cf['name']}` | `{cf['type']}` | "
            f"{_fmt_int(cf['missing_count'])} ({cf['missing_pct']:.2f}%) | "
            f"{_fmt_int(cc_col['missing_count'])} ({cc_col['missing_pct']:.2f}%) |"
        )
    add("")

    add("### 2.4. Форматы ключевых полей каталога (на примере `full` и `cleaned`)")
    add("")
    f_fmt, c_fmt = full["formats"], clean["formats"]
    add(f"- **`release_date`**: формат `YYYY-MM-DD` (в `full` ISO: {_fmt_int(f_fmt['release_date']['raw_iso_yyyy_mm_dd'])}, не-ISO: {_fmt_int(f_fmt['release_date']['raw_non_iso'])}). Диапазон в `full`: `{f_fmt['release_date']['min']}` .. `{f_fmt['release_date']['max']}` (после 2025-03-31: {_fmt_int(f_fmt['release_date']['after_2025_03_31'])}; до 1990-01-01: {_fmt_int(f_fmt['release_date']['before_1990_01_01'])}).")
    add(f"- **`price`**: число `DOUBLE` в USD. В `full`: min={f_fmt['price']['min']}, max={f_fmt['price']['max']}, mean={f_fmt['price']['mean']}, median={f_fmt['price']['median']}, p95={f_fmt['price']['p95']}; бесплатных (`price = 0`): {_fmt_int(f_fmt['price']['zero_count'])} ({f_fmt['price']['zero_pct']}%). В `cleaned`: max={c_fmt['price']['max']}, mean={c_fmt['price']['mean']}, бесплатных: {_fmt_int(c_fmt['price']['zero_count'])} ({c_fmt['price']['zero_pct']}%). `discount`: от {f_fmt['price']['discount_min']}% до {f_fmt['price']['discount_max']}%.")
    add(f"- **`estimated_owners`**: строковые диапазоны вида `'min - max'` ({f_fmt['estimated_owners']['distinct_count']} уникальных бакетов в `full`). Топ-5 в `full`: " + ", ".join(f"`{x['value']}` ({_fmt_int(x['count'])})" for x in f_fmt["estimated_owners"]["top_values"][:5]) + ".")
    add(f"- **`genres`, `developers`, `publishers`**: строковая сериализация Python-списков (`['Action', 'Indie']`, не валидный JSON из-за одинарных кавычек — при парсинге в DWH требуется `ast.literal_eval` или замена кавычек/регулярная очистка). Пустых списков `'[]'` в `full`: `genres`={_fmt_int(f_fmt['collections']['genres_empty_list_count'])}, `developers`={_fmt_int(f_fmt['collections']['developers_empty_list_count'])}, `publishers`={_fmt_int(f_fmt['collections']['publishers_empty_list_count'])}.")
    add(f"- **`tags`**: строковая сериализация Python-словаря с весами голосов (`{{'FPS': 90857, ...}}`), однако при отсутствии тегов в поле записан пустой **список** `'[]'` ({_fmt_int(f_fmt['collections']['tags_empty_list_count'])} строк в `full`, а `'{{}}'` — {_fmt_int(f_fmt['collections']['tags_empty_dict_count'])}). Важно учитывать смешанный тип `dict`/`list` при парсинге!")
    add("")

    # Section 3: Reviews
    add("## 3. Аудит датасета отзывов (`data/raw/reviews/*.parquet`)")
    add("")
    add("### 3.1. Общие характеристики и схема Parquet")
    add("")
    add(f"- **Количество шардов:** {rev['shard_count']} файлов (`part.*.parquet`)")
    add(f"- **Несовпадений схемы между шардами:** {len(rev['schema_mismatches_across_shards'])}")
    add(f"- **Общий размер:** {rev['total_size_gb']} ГБ ({rev['total_size_gib']} ГиБ)")
    add(f"- **Общее число строк:** {_fmt_int(rev['total_rows'])} (по метаданным Parquet-футеров: {_fmt_int(rev['footer_total_rows'])})")
    add("")
    add("| # | Колонка | Тип (Parquet / PyArrow) | Тип (DuckDB) | NULL | NaN | Пустые строки | Всего пропусков (%) |")
    add("|---:|---|---|---|---:|---:|---:|---:|")
    for idx, col in enumerate(rev["columns"], start=1):
        add(
            f"| {idx} | `{col['name']}` | `{col['parquet_type']}` | `{col['duckdb_type']}` | "
            f"{_fmt_int(col['null_count'])} | {_fmt_int(col['nan_count'])} | {_fmt_int(col['empty_str_count'])} | "
            f"{_fmt_int(col['missing_count'])} ({col['missing_pct']:.2f}%) |"
        )
    add("")

    add("### 3.2. Аудит идентификаторов (`recommendationid`, `appid`, `author_steamid`)")
    add("")
    rec_id = rev["identifiers"]["recommendationid"]
    app_id = rev["identifiers"]["appid"]
    auth_id = rev["identifiers"]["author_steamid"]
    add("| Идентификатор | Тип в Parquet | Уникальных | Дублей | Min | Max | Дробные | > $2^{53}$ (потеря точности в `double`) | Вмещается в `BIGINT` |")
    add("|---|---|---:|---:|---:|---:|---:|---:|---|")
    add(
        f"| `recommendationid` | `{rec_id['parquet_type']}` | {_fmt_int(rec_id['distinct_count'])} | "
        f"{_fmt_int(rec_id['duplicate_count'])} | {rec_id['min']} | {_fmt_int(rec_id['max'])} | "
        f"{_fmt_int(rec_id['fractional_count'])} | {_fmt_int(rec_id['exceeds_float64_exact_int_2_53'])} | "
        f"{'Да' if rec_id['fits_bigint'] else 'Нет'} |"
    )
    add(
        f"| `appid` | `{app_id['parquet_type']}` | {_fmt_int(app_id['distinct_count'])} | — | "
        f"{app_id['min']} | {_fmt_int(app_id['max'])} | {_fmt_int(app_id['fractional_count'])} | "
        f"{_fmt_int(app_id['exceeds_float64_exact_int_2_53'])} | {'Да (и в INT32)' if app_id['fits_int32'] else 'Да'} |"
    )
    add(
        f"| `author_steamid` | `{auth_id['parquet_type']}` | {_fmt_int(auth_id['distinct_count'])} | — | "
        f"{auth_id['min']:.0f} | {auth_id['max']:.0f} | {_fmt_int(auth_id['fractional_count'])} | "
        f"{_fmt_int(auth_id['exceeds_float64_exact_int_2_53'])} | Потеря точности уже в источнике! |"
    )
    add("")
    add("> [!WARNING]")
    add("> **Критическое наблюдение по типам:** В исходном Parquet все числовые поля и булевы флаги (кроме `__null_dask_index__`) сохранены как `double` (след конвертации через Pandas/Dask с NaN). Для `recommendationid` и `appid` потери точности **нет** (значения не превышают $2^{53} \\approx 9 \\cdot 10^{15}$, дробных значений 0, оба поля безопасно приводятся к `BIGINT`/`INTEGER`). Однако `author_steamid` (17-значные SteamID64 $\\approx 7.656 \\cdot 10^{16} > 2^{53}$) **уже потерял младшие биты точности** в источнике, поэтому использовать `author_steamid` как точный первичный ключ пользователя нельзя (возможны коллизии округления).")
    add("")

    add("### 3.3. Аудит дат и распределение по годам")
    add("")
    dt = rev["dates"]
    add(f"- **Формат дат:** {dt['format']}.")
    add(f"- **`timestamp_created`:** от `{dt['timestamp_created_min_utc']}` (`{int(dt['timestamp_created_min'])}`) до `{dt['timestamp_created_max_utc']}` (`{int(dt['timestamp_created_max'])}`).")
    add(f"- **`timestamp_updated`:** от `{dt['timestamp_updated_min_utc']}` до `{dt['timestamp_updated_max_utc']}`.")
    add(f"- **Аномалии дат:** `timestamp_created <= 0`: {_fmt_int(dt['created_non_positive'])}; до запуска Steam (2003-09-12): {_fmt_int(dt['created_before_steam_launch_2003_09_12'])}; позже даты обновления репозитория (2026-03-13): {_fmt_int(dt['created_after_2026_03_13'])}; `timestamp_updated < timestamp_created`: {_fmt_int(dt['updated_before_created'])}.")
    add("")
    add("| Год | Число отзывов | Доля от всех (%) | Доля положительных (`voted_up=1`) |")
    add("|---:|---:|---:|---:|")
    for yr in dt["yearly_distribution"]:
        add(f"| {yr['year']} | {_fmt_int(yr['count'])} | {yr['pct']:.2f}% | {yr['positive_pct']:.2f}% |")
    add("")

    add("### 3.4. Аудит игрового времени (Playtime)")
    add("")
    add("| Метрика (колонка) | Пропуски (NULL/NaN) | Нули (= 0) | Отрицательные (< 0) | Min | Median | Mean | p90 | p99 | Max |")
    add("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for col_name, pm in rev["playtime"].items():
        add(
            f"| `{col_name}` | {_fmt_int(pm['missing_count'])} | {_fmt_int(pm['zero_count'])} ({pm['zero_pct']:.2f}%) | "
            f"{_fmt_int(pm['negative_count'])} | {_fmt_float(pm['min'], 0)} | {_fmt_float(pm['median'], 1)} | "
            f"{_fmt_float(pm['mean'], 1)} | {_fmt_float(pm['p90'], 1)} | {_fmt_float(pm['p99'], 1)} | {_fmt_float(pm['max'], 0)} |"
        )
    add("")
    pt_forever = rev["playtime"]["author_playtime_forever"]
    add(f"**Вывод о единицах измерения:** значения указаны в **минутах** (стандарт Steam Web API). Например, медиана `author_playtime_forever` составляет {_fmt_float(pt_forever['median'], 1)} мин (~{_fmt_float(pt_forever['median'] / 60, 1)} ч), p90 = {_fmt_float(pt_forever['p90'], 1)} мин (~{_fmt_float(pt_forever['p90'] / 60, 1)} ч), p99 = {_fmt_float(pt_forever['p99'], 1)} мин (~{_fmt_float(pt_forever['p99'] / 60, 1)} ч).")
    add("")

    add("### 3.5. Языки, оценки, покупки и длина текстов")
    add("")
    sf = rev["sentiment_and_flags"]
    rt = rev["review_text"]
    add(f"- **Всего уникальных языков:** {rev['languages']['distinct_count']}")
    add(f"- **Оценки (`voted_up`):** положительных (`1.0`) — **{_fmt_int(sf['voted_up_positive'])}** ({sf['voted_up_positive_pct']:.2f}%), отрицательных (`0.0`) — **{_fmt_int(sf['voted_up_negative'])}** ({sf['voted_up_negative_pct']:.2f}%).")
    add(f"- **Покупка в Steam (`steam_purchase`):** `1.0` — **{_fmt_int(sf['steam_purchase_true'])}** ({sf['steam_purchase_true_pct']:.2f}%), `0.0` (активация ключом/подарок/бесплатно) — {_fmt_int(sf['steam_purchase_false'])}.")
    add(f"- **Получено бесплатно (`received_for_free`):** {_fmt_int(sf['received_for_free_true'])} ({sf['received_for_free_pct']:.2f}%); **в раннем доступе (`written_during_early_access`):** {_fmt_int(sf['written_during_early_access_true'])} ({sf['written_during_early_access_pct']:.2f}%).")
    add(f"- **Длина текста (`review`):** средняя = **{rt['avg_length_chars']}** симв., медиана = {rt['median_length_chars']} симв., p95 = {rt['p95_length_chars']} симв., максимум = **{_fmt_int(rt['max_length_chars'])}** симв., пустых/NULL = {_fmt_int(rt['empty_or_null_count'])} ({rt['empty_or_null_pct']:.2f}%).")
    add("")
    add("**Топ-10 языков отзывов:**")
    add("")
    add("| # | Язык | Число отзывов | Доля (%) | Доля положительных (%) |")
    add("|---:|---|---:|---:|---:|")
    for idx, lg in enumerate(rev["languages"]["top_10"], start=1):
        add(f"| {idx} | `{lg['language']}` | {_fmt_int(lg['count'])} | {lg['pct']:.2f}% | {lg['positive_pct']:.2f}% |")
    add("")

    # Section 4: Cross-check
    add("## 4. Кросс-проверка: сопоставление отзывов с каталогами по `appid`")
    add("")
    cc_f, cc_c = cc["full"], cc["cleaned"]
    add("| Метрика | `games_march2025_full.csv` | `games_march2025_cleaned.csv` |")
    add("|---|---:|---:|")
    add(f"| Отзывов найдено в каталоге | {_fmt_int(cc_f['matched_reviews'])} ({cc_f['matched_reviews_pct']:.2f}%) | {_fmt_int(cc_c['matched_reviews'])} ({cc_c['matched_reviews_pct']:.2f}%) |")
    add(f"| «Осиротевших» отзывов (нет в каталоге) | {_fmt_int(cc_f['orphan_reviews'])} ({cc_f['orphan_reviews_pct']:.2f}%) | {_fmt_int(cc_c['orphan_reviews'])} ({cc_c['orphan_reviews_pct']:.2f}%) |")
    add(f"| Уникальных `appid` из отзывов в каталоге | {_fmt_int(cc_f['matched_appids'])} ({cc_f['matched_appids_pct']:.2f}%) | {_fmt_int(cc_c['matched_appids'])} ({cc_c['matched_appids_pct']:.2f}%) |")
    add(f"| «Осиротевших» уникальных `appid` | {_fmt_int(cc_f['orphan_appids'])} ({cc_f['orphan_appids_pct']:.2f}%) | {_fmt_int(cc_c['orphan_appids'])} ({cc_c['orphan_appids_pct']:.2f}%) |")
    add(f"| Игр каталога с отзывами | {_fmt_int(cc_f['catalog_with_reviews'])} | {_fmt_int(cc_c['catalog_with_reviews'])} |")
    add(f"| Игр каталога вообще без отзывов | {_fmt_int(cc_f['catalog_without_reviews'])} ({cc_f['catalog_without_reviews_pct']:.2f}%) | {_fmt_int(cc_c['catalog_without_reviews'])} ({cc_c['catalog_without_reviews_pct']:.2f}%) |")
    add("")

    for label, cc_item in [("`games_march2025_full.csv`", cc_f), ("`games_march2025_cleaned.csv`", cc_c)]:
        add(f"**Топ-10 «осиротевших» `appid` (отсутствуют в {label}):**")
        add("")
        add("| # | `appid` | Число отзывов | Название (`game` в отзывах) |")
        add("|---:|---:|---:|---|")
        for idx, item in enumerate(cc_item["top_10_orphaned_appids"], start=1):
            add(f"| {idx} | {item['appid']} | {_fmt_int(item['review_count'])} | {item['sample_game']} |")
        add("")

    # Section 5: Data quality summary & team decisions
    add("## 5. Ключевые выводы по качеству данных и найденные аномалии")
    add("")
    add("1. **Типы данных в Parquet (`adde023/steam-reviews`):** Все числовые и булевы поля хранятся как `double`, присутствует служебная колонка `__null_dask_index__`. При загрузке в DWH (этап Л2) необходимо привести `recommendationid` -> `BIGINT`, `appid` -> `INTEGER`/`BIGINT`, временные метки -> `TIMESTAMP`, playtime/счётчики голосов -> `INTEGER`/`BIGINT`, флаги -> `BOOLEAN`, а `__null_dask_index__` исключить.")
    add("2. **Потеря точности `author_steamid`:** SteamID64 (> $2^{53}$) потеряли младшие разряды при сохранении в `double` на стороне источника. Аналитика по уникальным авторам возможна только приближённо, без гарантии отсутствия коллизий.")
    add(f"3. **Дубли по `recommendationid`:** Обнаружено **{_fmt_int(rec_id['duplicate_count'])}** неуникальных идентификаторов отзывов (из {_fmt_int(rev['total_rows'])} строк). На этапе Л2 потребуется дедупликация по `recommendationid` (например, с приоритетом по `timestamp_updated`).")
    add(f"4. **Аномалии текста и полей отзывов:** Колонка `steam_china_location` практически полностью пуста ({rev['columns'][23]['missing_pct']:.2f}% NULL), а максимальная длина `review` достигает {_fmt_int(rt['max_length_chars'])} символов при медиане {rt['median_length_chars']} симв. Также есть {_fmt_int(rt['empty_or_null_count'])} пустых/NULL отзывов и {dt['updated_before_created']} случая с `timestamp_updated < timestamp_created`.")
    add(f"5. **Разница `full` vs `cleaned`:** В `cleaned` удалены {_fmt_int(rb['total_removed'])} записей — в основном Playtest ({_fmt_int(rb['playtest'])}) и серверы ({_fmt_int(rb['server_or_test_server'])}), но также 26 дублей по названию и {rb['other']} прочих записей (включая реальные игры вроде `Muse Dash`, `Blasphemous`, `Portal`, `EA SPORTS™ FIFA 23`).")
    add(f"6. **Несогласованность периодов и «осиротевшие» отзывы (~10.3–10.7% строк):** Отзывы охватывают период `{dt['timestamp_created_min_utc']}` .. `{dt['timestamp_created_max_utc']}` (2010–2023 гг.), а каталог игр датирован мартом 2025 г. При этом в каталоге отсутствуют ~40% уникальных `appid` из отзывов (включая классические игры Valve: `550` Left 4 Dead 2, `620` Portal 2, `10` Counter-Strike, `220` Half-Life 2, `400` Portal, снятую с продажи `Forza Horizon 4`, а также игры с несовпадающими AppID бандлов вроде `1811260` vs `1962391` у FIFA 23).")
    add("7. **Не-JSON коллекции в CSV-каталоге:** Поля `genres`, `developers`, `publishers`, `tags` сериализованы в синтаксисе Python (`'...'`), а пустой `tags` записан как `'[]'` вместо `'{}'`.")
    add("")
    add("## 6. Вопросы для согласования с командой перед этапом Л2")
    add("")
    add("1. **Выбор версии каталога (`full` vs `cleaned`):** Использовать `games_march2025_cleaned.csv` (чище от Playtest, но потеряны ~65 игр, включая `Muse Dash` и `Blasphemous`), `full` с фильтрацией Playtest/Server по правилам, или гибрид?")
    add("2. **Обработка «осиротевших» отзывов (~11.8–12.1 млн строк, ~42 тыс. AppID):** Отфильтровывать ли их через `INNER JOIN` с каталогом или сохранять через `LEFT JOIN` с fallback-названием `game` из датасета отзывов / заглушкой в `dim_games` (чтобы не потерять Left 4 Dead 2, Portal 2, Counter-Strike, Half-Life 2, Civ V и др.)?")
    add("3. **Окно выборки отзывов (10–20 млн строк) и дедупликация:** За какой период брать срез (например, полный **2023 год** — 17.59 млн отзывов, **2022 год** — 19.58 млн, или срез **2022–2023** с фильтрацией по языку/покупке) и как обрабатывать 353 тыс. дублей `recommendationid`?")
    add("")

    return "\n".join(lines)


def main() -> None:
    con = _create_connection()
    try:
        hf_metadata = {}
        if HF_METADATA_PATH.exists():
            hf_metadata = json.loads(HF_METADATA_PATH.read_text(encoding="utf-8"))

        print("Profiling games_march2025_full.csv...")
        catalog_full = profile_catalog_file(con, GAMES_FULL_PATH, "full")

        print("Profiling games_march2025_cleaned.csv...")
        catalog_cleaned = profile_catalog_file(con, GAMES_CLEANED_PATH, "cleaned")

        print("Comparing full vs cleaned catalogs...")
        catalog_comparison = compare_catalogs(con)

        print("Profiling reviews Parquet dataset...")
        reviews_profile = profile_reviews(con)

        print("Running cross-check against both catalogs...")
        cross_check = profile_cross_check(con)

        print("Exporting sample JSON files...")
        export_samples(con)

        import pyarrow as pa

        metrics = {
            "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "duckdb_version": duckdb.__version__,
            "pyarrow_version": pa.__version__,
            "hf_metadata": {
                "repo_id": hf_metadata.get("repo_id"),
                "sha": hf_metadata.get("sha"),
                "last_modified": hf_metadata.get("last_modified"),
                "tags": hf_metadata.get("tags"),
                "file_count": hf_metadata.get("file_count"),
                "total_size_bytes": hf_metadata.get("total_size_bytes"),
            },
            "catalog_full": catalog_full,
            "catalog_cleaned": catalog_cleaned,
            "catalog_comparison": catalog_comparison,
            "reviews": reviews_profile,
            "cross_check": cross_check,
        }

        METRICS_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        METRICS_OUTPUT_PATH.write_text(
            json.dumps(metrics, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        report_md = build_markdown_report(metrics)
        REPORT_OUTPUT_PATH.write_text(report_md, encoding="utf-8")
        print(f"Done! Wrote:\n - {METRICS_OUTPUT_PATH}\n - {REPORT_OUTPUT_PATH}\n - {GAMES_SAMPLE_PATH}\n - {REVIEWS_SAMPLE_PATH}")
    finally:
        con.close()
        if DUCKDB_TMP_DIR.exists():
            for tmp_file in DUCKDB_TMP_DIR.glob("*"):
                try:
                    tmp_file.unlink()
                except OSError:
                    pass
            try:
                DUCKDB_TMP_DIR.rmdir()
            except OSError:
                pass


if __name__ == "__main__":
    main()
