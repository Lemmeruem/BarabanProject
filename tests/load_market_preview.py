"""Load a cleaned CSV catalogue and one review shard into an empty QA database.

This is a test adapter, separate from team ingestion (L3/N3/N4).
"""

import argparse
import ast
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
from pyarrow import parquet


def load_games(db, path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        csv.field_size_limit(2**30)
        reader = csv.DictReader(stream)
        with db.cursor().copy("""
            COPY dds.game (appid, name, release_date, price, positive, negative, discount,
                           pct_pos_total, num_reviews_total, peak_ccu, average_playtime_forever)
            FROM STDIN
        """) as copy:
            for row in reader:
                copy.write_row((int(row["appid"]), row["name"], row["release_date"],
                                Decimal(row["price"]), *(
                                    int(row[name]) for name in (
                                        "positive", "negative", "discount", "pct_pos_total",
                                        "num_reviews_total", "peak_ccu", "average_playtime_forever")
                                )))
    db.execute("CREATE TEMP TABLE preview_labels (appid integer, kind text, name text) ON COMMIT DROP")
    with path.open(encoding="utf-8-sig", newline="") as stream, db.cursor().copy(
        "COPY preview_labels FROM STDIN"
    ) as copy:
        for row in csv.DictReader(stream):
            for field in ("genres", "developers"):
                for label in ast.literal_eval(row[field]):
                    if label.strip():
                        copy.write_row((int(row["appid"]), field, label.strip()))
    for kind in ("genre", "developer"):
        db.execute(f"""
            INSERT INTO dds.{kind} (name)
            SELECT DISTINCT name FROM preview_labels WHERE kind = %s
        """, (kind + "s",))
        db.execute(f"""
            INSERT INTO dds.game_{kind} (appid, {kind}_id)
            SELECT DISTINCT p.appid, s.{kind}_id
            FROM preview_labels p JOIN dds.{kind} s USING (name)
            WHERE p.kind = %s
        """, (kind + "s",))


def load_review_preview(db, path):
    by_appid = dict(db.execute("SELECT appid, game_key FROM dm.dim_game"))
    counts = Counter()
    ids = set()
    with parquet.ParquetFile(path) as shard:
        for batch in shard.iter_batches(
            batch_size=4096,
            columns=["appid", "recommendationid", "timestamp_created", "language", "voted_up"],
        ):
            for row in batch.to_pylist():
                appid = int(row["appid"])
                if appid not in by_appid or row["recommendationid"] in ids:
                    continue
                ids.add(row["recommendationid"])
                date = datetime.fromtimestamp(row["timestamp_created"], tz=timezone.utc)
                key = date.year * 10000 + date.month * 100 + date.day
                group = key, by_appid[appid], row["language"]
                counts[group + (bool(row["voted_up"]),)] += 1
    names = sorted({key[2] for key in counts})
    db.cursor().executemany("INSERT INTO dm.dim_language (language_name) VALUES (%s)",
                           [(name,) for name in names])
    languages = dict(db.execute("SELECT language_name, language_key FROM dm.dim_language"))
    groups = sorted({key[:3] for key in counts})
    with db.cursor().copy("""
        COPY dm.fact_review_daily (review_date_key, game_key, language_key,
                                   reviews_count, positive_count, negative_count) FROM STDIN
    """) as copy:
        for date, game, language in groups:
            positive = counts[date, game, language, True]
            negative = counts[date, game, language, False]
            copy.write_row((date, game, languages[language], positive + negative, positive, negative))
    return len(ids)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cleaned_csv", type=Path)
    parser.add_argument("review_shard", type=Path)
    args = parser.parse_args()
    with psycopg.connect() as db:
        database, = db.execute("SELECT current_database()").fetchone()
        if database != "baraban_kirill_check":
            raise SystemExit("Use the dedicated empty baraban_kirill_check database")
        if db.execute("SELECT EXISTS (SELECT 1 FROM dds.game)").fetchone()[0]:
            raise SystemExit("The test DDS catalogue must be empty")
        load_games(db, args.cleaned_csv)
        count, = db.execute("SELECT count(*) FROM dds.game").fetchone()
        db.execute("SELECT dm.refresh_market('2025-03-13'::date, %s)", (count,))
        matched = load_review_preview(db, args.review_shard)
        print(f"Preview loaded: {count} catalogue games and {matched} matched reviews")


if __name__ == "__main__":
    main()
