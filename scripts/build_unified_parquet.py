"""Build the unified sparse Steam DWH Stage L2 Parquet file using DuckDB + PyArrow.

Two-stage out-of-core pipeline to stay comfortably within 4 GB RAM:
1. DuckDB (memory_limit='4GB', threads=2, temp_directory='data/tmp') produces:
   - data/tmp/games_sorted.parquet   (all 94,948 games sorted by appid ASC)
   - data/tmp/reviews_sorted.parquet (~14.8M reviews sorted stably by
     timestamp_created, recommendationid, timestamp_updated, language, review)
2. PyArrow streams both sorted files in 100,000-row chunks, prepends contiguous
   row_seq (1..N), aligns the full 72-column sparse schema, and writes
   data/processed/steam_unified.parquet with ZSTD compression and exact
   ROW_GROUP_SIZE = 100_000.
"""

from __future__ import annotations

import shutil
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
GAMES_FULL_PATH = PROJECT_ROOT / "data" / "raw" / "games" / "games_march2025_full.csv"
REVIEWS_GLOB = PROJECT_ROOT / "data" / "raw" / "reviews" / "*.parquet"
OUTPUT_PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "steam_unified.parquet"
TMP_DIR = PROJECT_ROOT / "data" / "tmp"

ROW_GROUP_SIZE = 100_000
MEMORY_LIMIT = "4GB"
THREADS = 2


def _sql_path(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _ts_utc_expr(col: str) -> str:
    return (
        f"CASE WHEN {col} IS NULL OR isnan({col}) OR {col} <= 0 THEN NULL "
        f"ELSE to_timestamp(CAST({col} AS BIGINT)) AT TIME ZONE 'UTC' END"
    )


def _int_expr(col: str, target_type: str) -> str:
    return (
        f"CASE WHEN {col} IS NULL OR isnan({col}) THEN NULL "
        f"ELSE CAST({col} AS {target_type}) END"
    )


def _bool_expr(col: str) -> str:
    return (
        f"CASE WHEN {col} IS NULL OR isnan({col}) THEN NULL "
        f"ELSE CAST(CAST({col} AS BIGINT) AS BOOLEAN) END"
    )


def _table_iter_fixed_chunks(
    parquet_files: list[Path],
    target_schema: pa.Schema,
    chunk_size: int,
):
    """Yield PyArrow Tables of size `chunk_size` (except final chunk) across sorted files."""
    buffered_tables: list[pa.Table] = []
    buffered_rows = 0

    for pf_path in parquet_files:
        pf = pq.ParquetFile(pf_path)
        for batch in pf.iter_batches(batch_size=chunk_size):
            tbl = pa.Table.from_batches([batch]).cast(target_schema)
            buffered_tables.append(tbl)
            buffered_rows += tbl.num_rows
            while buffered_rows >= chunk_size:
                combined = (
                    buffered_tables[0]
                    if len(buffered_tables) == 1
                    else pa.concat_tables(buffered_tables)
                )
                yield combined.slice(0, chunk_size)
                remainder = combined.slice(chunk_size)
                if remainder.num_rows > 0:
                    buffered_tables = [remainder]
                    buffered_rows = remainder.num_rows
                else:
                    buffered_tables = []
                    buffered_rows = 0

    if buffered_rows > 0:
        combined = (
            buffered_tables[0]
            if len(buffered_tables) == 1
            else pa.concat_tables(buffered_tables)
        )
        yield combined


def build_unified_parquet() -> None:
    start_ts = time.perf_counter()
    OUTPUT_PARQUET_PATH.parent.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)

    games_tmp_parquet = TMP_DIR / "games_sorted.parquet"
    reviews_tmp_parquet = TMP_DIR / "reviews_sorted.parquet"
    duckdb_spill_dir = TMP_DIR / "duckdb_spill"
    duckdb_spill_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")
    try:
        con.execute(f"PRAGMA memory_limit='{MEMORY_LIMIT}';")
        con.execute(f"PRAGMA threads={THREADS};")
        con.execute(f"PRAGMA temp_directory='{_sql_path(duckdb_spill_dir)}';")
        con.execute("PRAGMA preserve_insertion_order=false;")

        games_src = f"read_csv('{_sql_path(GAMES_FULL_PATH)}', auto_detect=true, sample_size=-1)"
        reviews_src = f"read_parquet('{_sql_path(REVIEWS_GLOB)}')"

        catalog_schema = con.execute(f"DESCRIBE SELECT * FROM {games_src}").fetchall()
        catalog_cols = [(col_name, col_type) for col_name, col_type, *_ in catalog_schema if col_name != "appid"]

        review_specs: list[tuple[str, str, str]] = [
            ("recommendationid", "BIGINT", _int_expr("recommendationid", "BIGINT")),
            ("game", "VARCHAR", "game"),
            ("author_steamid", "BIGINT", _int_expr("author_steamid", "BIGINT")),
            ("author_num_games_owned", "INTEGER", _int_expr("author_num_games_owned", "INTEGER")),
            ("author_num_reviews", "INTEGER", _int_expr("author_num_reviews", "INTEGER")),
            ("author_playtime_forever", "INTEGER", _int_expr("author_playtime_forever", "INTEGER")),
            ("author_playtime_last_two_weeks", "INTEGER", _int_expr("author_playtime_last_two_weeks", "INTEGER")),
            ("author_playtime_at_review", "INTEGER", _int_expr("author_playtime_at_review", "INTEGER")),
            ("author_last_played", "TIMESTAMP", _ts_utc_expr("author_last_played")),
            ("language", "VARCHAR", "language"),
            ("review", "VARCHAR", "review"),
            ("timestamp_created", "TIMESTAMP", _ts_utc_expr("timestamp_created")),
            ("timestamp_updated", "TIMESTAMP", _ts_utc_expr("timestamp_updated")),
            ("voted_up", "BOOLEAN", _bool_expr("voted_up")),
            ("votes_up", "INTEGER", _int_expr("votes_up", "INTEGER")),
            ("votes_funny", "BIGINT", _int_expr("votes_funny", "BIGINT")),
            ("weighted_vote_score", "DOUBLE", "CASE WHEN weighted_vote_score IS NULL OR isnan(weighted_vote_score) THEN NULL ELSE weighted_vote_score END"),
            ("comment_count", "BIGINT", _int_expr("comment_count", "BIGINT")),
            ("steam_purchase", "BOOLEAN", _bool_expr("steam_purchase")),
            ("received_for_free", "BOOLEAN", _bool_expr("received_for_free")),
            ("written_during_early_access", "BOOLEAN", _bool_expr("written_during_early_access")),
            ("hidden_in_steam_china", "BOOLEAN", _bool_expr("hidden_in_steam_china")),
        ]

        game_select = [
            "'game'::VARCHAR AS record_type",
            "CAST(appid AS INTEGER) AS appid",
            "CAST(release_date AS TIMESTAMP) AS event_ts",
        ]
        for col_name, _ in catalog_cols:
            q_col = '"' + col_name.replace('"', '""') + '"'
            game_select.append(f"{q_col} AS {q_col}")
        for r_col, r_type, _ in review_specs:
            game_select.append(f"CAST(NULL AS {r_type}) AS {r_col}")

        review_select = [
            "'review'::VARCHAR AS record_type",
            "CAST(appid AS INTEGER) AS appid",
            f"{_ts_utc_expr('timestamp_created')} AS event_ts",
        ]
        for col_name, col_type in catalog_cols:
            q_col = '"' + col_name.replace('"', '""') + '"'
            review_select.append(f"CAST(NULL AS {col_type}) AS {q_col}")
        for r_col, _, r_expr in review_specs:
            review_select.append(f"{r_expr} AS {r_col}")

        print(f"[1/3] Exporting sorted games to {games_tmp_parquet.name} (memory_limit={MEMORY_LIMIT}, threads={THREADS})...")
        con.execute(
            f"""
            COPY (
                SELECT {', '.join(game_select)}
                FROM {games_src}
                ORDER BY appid ASC
            ) TO '{_sql_path(games_tmp_parquet)}' (
                FORMAT PARQUET,
                COMPRESSION SNAPPY,
                ROW_GROUP_SIZE {ROW_GROUP_SIZE}
            );
            """
        )

        print(f"[2/3] Filtering (~13%) and sorting reviews to {reviews_tmp_parquet.name}...")
        con.execute(
            f"""
            COPY (
                SELECT {', '.join(review_select)}
                FROM {reviews_src}
                WHERE CAST(recommendationid AS BIGINT) % 100 < 13
                ORDER BY
                    timestamp_created ASC NULLS LAST,
                    recommendationid ASC NULLS LAST,
                    timestamp_updated ASC NULLS LAST,
                    language ASC NULLS LAST,
                    review ASC NULLS LAST
            ) TO '{_sql_path(reviews_tmp_parquet)}' (
                FORMAT PARQUET,
                COMPRESSION SNAPPY,
                ROW_GROUP_SIZE {ROW_GROUP_SIZE}
            );
            """
        )
    finally:
        con.close()

    print(f"[3/3] Streaming merge + assigning row_seq -> {OUTPUT_PARQUET_PATH} (ZSTD, ROW_GROUP_SIZE={ROW_GROUP_SIZE})...")
    base_schema = pq.read_schema(games_tmp_parquet)
    # Remove any pandas/duckdb metadata so schema is clean
    clean_base_fields = [pa.field(f.name, f.type, nullable=True) for f in base_schema]
    clean_base_schema = pa.schema(clean_base_fields)
    out_schema = pa.schema([pa.field("row_seq", pa.int64(), nullable=False)] + clean_base_fields)

    row_seq_start = 1
    tmp_out = OUTPUT_PARQUET_PATH.with_suffix(".parquet.tmp")
    with pq.ParquetWriter(tmp_out, out_schema, compression="zstd", use_dictionary=True) as writer:
        for chunk in _table_iter_fixed_chunks(
            [games_tmp_parquet, reviews_tmp_parquet],
            clean_base_schema,
            ROW_GROUP_SIZE,
        ):
            n = chunk.num_rows
            seq_arr = pa.array(range(row_seq_start, row_seq_start + n), type=pa.int64())
            out_tbl = pa.Table.from_arrays(
                [seq_arr] + [chunk.column(i) for i in range(chunk.num_columns)],
                schema=out_schema,
            )
            writer.write_table(out_tbl, row_group_size=ROW_GROUP_SIZE)
            row_seq_start += n

    if OUTPUT_PARQUET_PATH.exists():
        OUTPUT_PARQUET_PATH.unlink()
    tmp_out.rename(OUTPUT_PARQUET_PATH)

    # Clean up contents of temporary folder (keep empty data/tmp)
    if TMP_DIR.exists():
        for item in TMP_DIR.iterdir():
            if item.is_dir():
                shutil.rmtree(item, ignore_errors=True)
            else:
                try:
                    item.unlink()
                except OSError:
                    pass

    elapsed = time.perf_counter() - start_ts
    size_bytes = OUTPUT_PARQUET_PATH.stat().st_size
    print(
        f"Finished in {elapsed:.1f}s! Total rows: {row_seq_start - 1:,} | "
        f"File size: {size_bytes:,} bytes ({size_bytes / (1024**3):.3f} GiB)"
    )


if __name__ == "__main__":
    build_unified_parquet()
