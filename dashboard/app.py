"""K5 market dashboard. The PostgreSQL account only needs access to DM."""

import logging
import os
from pathlib import Path

import pandas as pd
import psycopg
from psycopg.rows import dict_row
import streamlit as st


LOG = logging.getLogger(__name__)
REPORT = Path(__file__).with_name("market_report.sql").read_text(encoding="utf-8")
SEGMENTS = {
    "free": "Бесплатные",
    "0-5": "0,01–5",
    "5-10": "5,01–10",
    "10-20": "10,01–20",
    "20-50": "20,01–50",
    "50+": "От 50,01",
}


def options(rows, key, label):
    return {None: "Все", **{row[key]: str(row[label]) for row in rows}}


def display_number(value, decimals=0):
    if value is None:
        return "—"
    return f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")


def load_report():
    with psycopg.connect(
        row_factory=dict_row,
        connect_timeout=5,
        options="-c statement_timeout=15000",
    ) as db:
        db.read_only = True
        db.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        snapshots = [r["full_date"] for r in db.execute("""
            SELECT DISTINCT d.full_date
            FROM dm.fact_market_snapshot f JOIN dm.dim_date d ON d.date_key = f.snapshot_date_key
            ORDER BY d.full_date DESC
        """)]
        if not snapshots:
            st.info("Сначала опубликуйте снимок рынка в PostgreSQL.")
            st.stop()
        snapshot = st.sidebar.selectbox("Дата снимка каталога", snapshots)
        years = options(db.execute("""
            SELECT DISTINCT release_year FROM dm.market_games(%s)
            WHERE release_year IS NOT NULL ORDER BY release_year DESC
        """, (snapshot,)), "release_year", "release_year")
        genres = options(db.execute("""
            SELECT d.genre_key, d.genre_name
            FROM dm.dim_genre d
            WHERE EXISTS (SELECT 1 FROM dm.bridge_game_genre b WHERE b.genre_key = d.genre_key)
            ORDER BY d.genre_name
        """), "genre_key", "genre_name")
        segments = {None: "Все"}
        for row in db.execute("SELECT price_segment_key, label FROM dm.dim_price_segment ORDER BY min_price"):
            segments[row["price_segment_key"]] = SEGMENTS.get(row["label"], row["label"])
        year = st.sidebar.selectbox("Год релиза", years, format_func=years.__getitem__)
        genre = st.sidebar.selectbox("Жанр", genres, format_func=genres.__getitem__)
        segment = st.sidebar.selectbox("Ценовой сегмент", segments, format_func=segments.__getitem__)
        review_window = db.execute("""
            SELECT min(d.full_date) AS start, max(d.full_date) AS finish
            FROM dm.fact_review_daily f JOIN dm.dim_date d ON d.date_key = f.review_date_key
        """).fetchone()
        start, finish = review_window["start"], review_window["finish"]
        if start is not None and start < finish:
            dates = st.sidebar.date_input("Период создания отзывов (UTC)", (start, finish),
                                          min_value=start, max_value=finish)
            if len(dates) != 2:
                st.info("Выберите обе границы периода отзывов.")
                st.stop()
            start, finish = dates
        params = dict(snapshot=snapshot, year=year, genre=genre, segment=segment,
                      review_from=start, review_to=finish)
        return snapshot, db.execute(REPORT, params).fetchone()["report"], review_window


def main():
    st.set_page_config(page_title="Рынок игр Steam", layout="wide")
    st.title("Рынок игр Steam")
    try:
        snapshot, report, review_window = load_report()
    except psycopg.Error as error:
        LOG.warning("Market query failed (%s, SQLSTATE %s)", type(error).__name__, error.sqlstate)
        st.error("Не удалось прочитать витрину. Проверьте подключение PostgreSQL и применение sql/50_market.sql.")
        return

    st.caption(f"Снимок каталога: {snapshot:%d.%m.%Y} · {os.getenv('STEAM_MARKET_SCOPE', 'Каталог проекта')}")
    total = report["totals"]
    cols = st.columns(4)
    cols[0].metric("Игры в срезе", display_number(total["games"]))
    cols[1].metric("Студии с известным именем", display_number(total["studios"]))
    cols[2].metric("Медианная цена платных игр", display_number(total["median_price"], 2))
    pct = total["catalog_positive_pct"]
    cols[3].metric("Положительные в каталоге", f"{display_number(pct, 1)} %" if pct is not None else "—")
    st.caption(f"Известная цена: {display_number(total['priced_games'])} игр. "
               f"Нулевая цена: {display_number(total['free_games'])}. "
               f"Оценок в знаменателе: {display_number(total['catalog_ratings'])}. "
               "Цена показана в единицах источника.")
    if total["games"] == 0:
        st.info("В снимке нет игр, подходящих под выбранные фильтры.")
        return

    catalogue, rating = st.tabs(["Каталог", "Отзывы по годам"])
    with catalogue:
        releases, genres = st.columns(2)
        with releases:
            st.subheader("Релизы по годам")
            data = [r for r in report["releases"] if r["year"] is not None]
            if data:
                chart = pd.DataFrame(data).rename(columns={"year": "Год", "games": "Игры"})
                chart["Год"] = chart["Год"].astype(str)
                st.bar_chart(chart, x="Год", y="Игры")
            unknown = sum(r["games"] for r in report["releases"] if r["year"] is None)
            st.caption(f"Релиз не датирован у {display_number(unknown)} игр.")
        with genres:
            st.subheader("Игры по жанрам")
            chart = pd.DataFrame(report["genres"][:12]).rename(columns={"genre": "Жанр", "games": "Игры"})
            st.bar_chart(chart, x="Жанр", y="Игры", horizontal=True)
            st.caption("Первые 12 групп. Игра может встречаться в нескольких жанрах.")
        st.subheader("Ценовые сегменты")
        prices = pd.DataFrame(report["prices"])
        prices["segment"] = prices["segment"].map(lambda key: SEGMENTS.get(key, key))
        st.dataframe(prices.rename(columns={"segment": "Цена", "games": "Игры",
                                          "ratings": "Оценки", "positive_pct": "Положительные, %"}),
                     hide_index=True)
    with rating:
        if not report["reviews"]:
            if review_window["start"] is None:
                st.info("Витрина отзывов пока не заполнена. После загрузки Н4 здесь появится динамика.")
            else:
                st.info("В выбранном срезе нет загруженных отзывов.")
        else:
            st.caption("Здесь показаны загруженные индивидуальные отзывы. "
                       "Их объём зависит от выборки Л2. Отзыв не означает продажу.")
            rows = pd.DataFrame(report["reviews"]).rename(columns={
                "year": "Год", "reviews": "Отзывы", "valid_votes": "Оценки",
                "positive_pct": "Положительные, %",
            })
            rows["Год"] = rows["Год"].astype(str)
            st.bar_chart(rows, x="Год", y="Отзывы")
            st.line_chart(rows, x="Год", y="Положительные, %")
            st.dataframe(rows, hide_index=True)


if __name__ == "__main__":
    main()
