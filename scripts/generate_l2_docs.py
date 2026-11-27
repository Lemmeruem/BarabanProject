"""Generate docs/L2_parquet_spec.md and formatted docs/L2_parquet_spec.docx from L1 & L2 metrics."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Cm, Pt, RGBColor

PROJECT_ROOT = Path(__file__).resolve().parent.parent
L1_METRICS_PATH = PROJECT_ROOT / "docs" / "L1_profile_metrics.json"
L2_METRICS_PATH = PROJECT_ROOT / "docs" / "L2_verification_metrics.json"
MD_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L2_parquet_spec.md"
DOCX_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L2_parquet_spec.docx"


COLUMN_METADATA: dict[str, tuple[str, str, str]] = {
    # Common technical columns
    "row_seq": ("BIGINT", "game, review", "Сквозной порядковый номер строки (1..N) для батч-чтения и журнала загрузок Л3"),
    "record_type": ("VARCHAR(16)", "game, review", "Тип записи: 'game' (карточка игры) или 'review' (отзыв)"),
    "appid": ("INTEGER", "game, review", "Идентификатор приложения Steam (общий ключ связи)"),
    "event_ts": ("TIMESTAMP", "game, review", "Унифицированная метка времени UTC: release_date для 'game', timestamp_created для 'review'"),
    # Catalog columns (games_march2025_full.csv)
    "name": ("TEXT", "game", "Название игры в каталоге Steam"),
    "release_date": ("DATE", "game", "Дата релиза игры"),
    "required_age": ("INTEGER", "game", "Возрастной рейтинг (0, 17, 18 и т.п.)"),
    "price": ("DOUBLE PRECISION", "game", "Текущая цена в USD (0.0 для бесплатных)"),
    "dlc_count": ("INTEGER", "game", "Количество DLC у игры"),
    "detailed_description": ("TEXT", "game", "Подробное описание игры (HTML/текст)"),
    "about_the_game": ("TEXT", "game", "Раздел 'Об игре' со страницы Steam"),
    "short_description": ("TEXT", "game", "Краткое описание игры"),
    "reviews": ("TEXT", "game", "Редакционные цитаты прессы на странице магазина (часто NULL)"),
    "header_image": ("TEXT", "game", "URL обложки игры"),
    "website": ("TEXT", "game", "Официальный сайт игры"),
    "support_url": ("TEXT", "game", "URL службы поддержки"),
    "support_email": ("TEXT", "game", "Email поддержки"),
    "windows": ("BOOLEAN", "game", "Поддержка Windows"),
    "mac": ("BOOLEAN", "game", "Поддержка macOS"),
    "linux": ("BOOLEAN", "game", "Поддержка Linux"),
    "metacritic_score": ("INTEGER", "game", "Оценка Metacritic (0 при отсутствии)"),
    "metacritic_url": ("TEXT", "game", "URL страницы на Metacritic"),
    "achievements": ("INTEGER", "game", "Количество достижений Steam"),
    "recommendations": ("INTEGER", "game", "Счётчик рекомендаций из карточки каталога"),
    "notes": ("TEXT", "game", "Предупреждения о контенте (18+, насилие и т.п.)"),
    "supported_languages": ("TEXT", "game", "Список поддерживаемых языков интерфейса (Python-список)"),
    "full_audio_languages": ("TEXT", "game", "Список языков с полной озвучкой (Python-список)"),
    "packages": ("TEXT", "game", "Список пакетов/изданий и цен (Python-список словарей)"),
    "developers": ("TEXT", "game", "Список разработчиков (Python-список; парсится на слое DDS)"),
    "publishers": ("TEXT", "game", "Список издателей (Python-список; парсится на слое DDS)"),
    "categories": ("TEXT", "game", "Категории/функции Steam (Python-список)"),
    "genres": ("TEXT", "game", "Жанры игры (Python-список; парсится на слое DDS)"),
    "screenshots": ("TEXT", "game", "Список URL скриншотов (Python-список)"),
    "movies": ("TEXT", "game", "Список URL трейлеров (Python-список)"),
    "user_score": ("INTEGER", "game", "Пользовательский рейтинг в источнике"),
    "score_rank": ("DOUBLE PRECISION", "game", "Ранг оценки (99.96% NULL)"),
    "positive": ("INTEGER", "game", "Счётчик положительных обзоров в каталоге"),
    "negative": ("INTEGER", "game", "Счётчик отрицательных обзоров в каталоге"),
    "estimated_owners": ("VARCHAR(64)", "game", "Диапазон оценочного числа владельцев ('min - max')"),
    "average_playtime_forever": ("INTEGER", "game", "Среднее игровое время за всё время (минуты)"),
    "average_playtime_2weeks": ("INTEGER", "game", "Среднее игровое время за последние 2 недели (минуты)"),
    "median_playtime_forever": ("INTEGER", "game", "Медианное игровое время за всё время (минуты)"),
    "median_playtime_2weeks": ("INTEGER", "game", "Медианное игровое время за 2 недели (минуты)"),
    "discount": ("INTEGER", "game", "Текущая скидка в процентах (0..100)"),
    "peak_ccu": ("INTEGER", "game", "Пиковый одновременный онлайн"),
    "tags": ("TEXT", "game", "Словарь тегов и весов голосов (Python-dict; при пустоте '[]')"),
    "pct_pos_total": ("INTEGER", "game", "Процент положительных отзывов за всё время"),
    "num_reviews_total": ("INTEGER", "game", "Общее число отзывов в каталоге"),
    "pct_pos_recent": ("INTEGER", "game", "Процент положительных недавних отзывов"),
    "num_reviews_recent": ("INTEGER", "game", "Число недавних отзывов в каталоге"),
    # Review columns (adde023/steam-reviews)
    "recommendationid": ("BIGINT", "review", "ID отзыва в Steam (не дедуплицирован на Л2, используется в DDS)"),
    "game": ("TEXT", "review", "Название игры из датасета отзывов (fallback для осиротевших AppID)"),
    "author_steamid": ("BIGINT", "review", "SteamID64 автора (ВНИМАНИЕ: младшие биты потеряны ещё в double-источнике)"),
    "author_num_games_owned": ("INTEGER", "review", "Число игр на аккаунте автора"),
    "author_num_reviews": ("INTEGER", "review", "Число отзывов автора"),
    "author_playtime_forever": ("INTEGER", "review", "Суммарное время автора в игре (минуты)"),
    "author_playtime_last_two_weeks": ("INTEGER", "review", "Время автора в игре за 2 недели (минуты)"),
    "author_playtime_at_review": ("INTEGER", "review", "Время автора в игре на момент публикации отзыва (минуты)"),
    "author_last_played": ("TIMESTAMP", "review", "Время последнего запуска игры (UTC; значения <= 0 заменены на NULL)"),
    "language": ("VARCHAR(32)", "review", "Язык отзыва в Steam (english, schinese, russian и др.)"),
    "review": ("TEXT", "review", "Полный текст отзыва"),
    "timestamp_created": ("TIMESTAMP", "review", "Дата и время создания отзыва (UTC)"),
    "timestamp_updated": ("TIMESTAMP", "review", "Дата и время последнего редактирования отзыва (UTC)"),
    "voted_up": ("BOOLEAN", "review", "Оценка отзыва: true (рекомендую), false (не рекомендую)"),
    "votes_up": ("INTEGER", "review", "Число голосов 'Полезно'"),
    "votes_funny": ("BIGINT", "review", "Число голосов 'Забавно' (BIGINT из-за значений до 4 294 967 295)"),
    "weighted_vote_score": ("DOUBLE PRECISION", "review", "Взвешенный рейтинг полезности отзыва Steam"),
    "comment_count": ("BIGINT", "review", "Количество комментариев к отзыву (BIGINT из-за 4 294 967 295)"),
    "steam_purchase": ("BOOLEAN", "review", "Игра куплена напрямую в Steam"),
    "received_for_free": ("BOOLEAN", "review", "Игра получена бесплатно"),
    "written_during_early_access": ("BOOLEAN", "review", "Отзыв написан в период раннего доступа"),
    "hidden_in_steam_china": ("BOOLEAN", "review", "Флаг скрытия отзыва в Steam China"),
}


def _fmt_int(val: int | float | None) -> str:
    if val is None:
        return "—"
    return f"{int(val):,}".replace(",", " ")


def _fmt_pct(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "—"
    return f"{val:.{digits}f}%"


def build_markdown(l1: dict[str, Any], l2: dict[str, Any]) -> str:
    cnt = l2["counts"]
    oi = l2["order_and_isolation"]
    rep = l2["representativeness"]
    st = l2["streaming_batch_test"]
    checks = l2["checks"]

    lines: list[str] = []
    add = lines.append

    add("# Спецификация единого входного Parquet-файла (Этап Л2: Steam DWH)")
    add("")
    add(f"- **Целевой артефакт:** `{l2['file_path']}`")
    add(f"- **Скрипт сборки:** `scripts/build_unified_parquet.py`")
    add(f"- **Скрипт верификации:** `scripts/verify_unified_parquet.py`")
    add(f"- **Статус верификации:** **{'ПРОЙДЕНА УСПЕШНО (10/10 проверок)' if l2['all_checks_passed'] else 'ОШИБКА'}**")
    add("")

    add("## 1. Зафиксированные проектные решения и правила отбора")
    add("")
    add("По результатам первичного аудита источников (Л1) для формирования единого входного датасета Л2 утверждены следующие правила:")
    add("")
    add("1. **Источник каталога игр — `games_march2025_full.csv` (94 948 записей):** выбран полный каталог вместо `cleaned`, так как в `cleaned` ошибочно выбыли 67 не-Playtest записей (включая `Muse Dash`, `Blasphemous`, `Portal`, `EA SPORTS™ FIFA 23`). Удаление `Playtest`, серверов и дублей названий вынесено на слой очистки DDS.")
    add("2. **Сохранение «осиротевших» отзывов:** отзывы, чьи `appid` отсутствуют в каталоге, **не отфильтровываются** через `INNER JOIN`. Это сохраняет классические игры Valve (`550`, `620`, `10`, `220`, `400`), снятые с продажи тайтлы (`Forza Horizon 4`) и позволяет проверить логику обработки неизвестных `appid` (заглушка `Unknown` / fallback `game`) на слое DDS.")
    add("3. **Детерминированный отбор ~13% отзывов (`CAST(recommendationid AS BIGINT) % 100 < 13`):** в отличие от обрезки по одному году, детерминированное хэширование по остатку ID сохраняет все годы публикации (2010–2023) для анализа жизненного цикла игр, пропорции по языкам, долю положительных оценок и гарантирует попадание всех дубликатов выбранных `recommendationid`. Итоговый объём составил **14 805 434** отзывов (целевой диапазон 10–20 млн).")
    add("4. **Сохранение дублей `recommendationid` на этапе Л2:** дедупликация перенесена в слой DDS; в выборке зафиксировано **46 063** дублирующихся идентификаторов отзыва (сохранены вместе с оригинальными версиями для отработки правила дедупликации по `timestamp_updated`).")
    add("5. **Разреженная единая схема без размножения карточек игр:** строки `'game'` и `'review'` объединены через `UNION ALL` в единую таблицу из 72 колонок. Поля каталога заполнены только у `'game'` (у `'review'` строго `NULL`), поля отзывов — только у `'review'` (у `'game'` строго `NULL`).")
    add("6. **Очистка и строгая типизация полей:** исключены служебная колонка `__null_dask_index__` и 100%-пустая `steam_china_location`; числовые/булевы поля отзывов приведены из исходного `double` к точным целочисленным, булевым и `TIMESTAMP` (UTC) типам. Для `author_last_played <= 0` выполнена замена на `NULL` (устранение фиктивных дат `1970-01-01`). Для `author_steamid` зафиксировано, что младшие биты точности были утрачены ещё в исходном Parquet (`double`, $> 2^{53}$). Конфликтов имён между каталогом и отзывами (кроме `appid`) не выявлено.")
    add("")

    add("## 2. Итоговые характеристики файла `steam_unified.parquet`")
    add("")
    add("| Параметр | Значение |")
    add("|---|---|")
    add(f"| Путь к файлу | `{l2['file_path']}` |")
    add(f"| Размер на диске | **{l2['file_size_gb']} ГБ / {l2['file_size_gib']} ГиБ** ({_fmt_int(l2['file_size_bytes'])} Б) |")
    add("| Сжатие и формат | Apache Parquet, **ZSTD**, `use_dictionary=True` |")
    add(f"| Размер группы строк (`ROW_GROUP_SIZE`) | **100 000** строк |")
    add(f"| Количество Row Groups | **{l2['num_row_groups']}** |")
    add(f"| Общее число колонок | **{l2['column_count']}** (4 общих + 46 каталога + 22 отзывов) |")
    add(f"| Общее число строк | **{_fmt_int(cnt['total_rows'])}** |")
    add(f"| Записей каталога (`record_type = 'game'`) | **{_fmt_int(cnt['game_rows'])}** (`row_seq`: {_fmt_int(oi['game_seq_range'][0])} .. {_fmt_int(oi['game_seq_range'][1])}) |")
    add(f"| Записей отзывов (`record_type = 'review'`) | **{_fmt_int(cnt['review_rows'])}** (`row_seq`: {_fmt_int(oi['review_seq_range'][0])} .. {_fmt_int(oi['review_seq_range'][1])}, {cnt['sampling_ratio_pct']:.2f}% от Л1) |")
    add("")

    add("## 3. Полная схема единого Parquet (72 колонки)")
    add("")
    add("| # | Колонка | Тип Parquet (PyArrow) | Рекомендуемый тип PostgreSQL | Относится к `record_type` | Описание |")
    add("|---:|---|---|---|---|---|")
    for idx, col in enumerate(l2["schema"], start=1):
        name = col["name"]
        pq_type = col["parquet_type"]
        pg_type, rec_types, desc = COLUMN_METADATA[name]
        add(f"| {idx} | `{name}` | `{pq_type}` | `{pg_type}` | `{rec_types}` | {desc} |")
    add("")

    add("## 4. Порядок сортировки и контракт потокового чтения для этапа Л3")
    add("")
    add("### 4.1. Гарантированный порядок строк")
    add("- **Блок 1 (`row_seq` 1 .. 94 948):** все записи каталога (`record_type = 'game'`), отсортированные по `appid ASC`. Это позволяет загрузчику Л3 сначала наполнить справочник/стейджинг игр, прежде чем начнут поступать отзывы.")
    add("- **Блок 2 (`row_seq` 94 949 .. 14 900 382):** все отобранные отзывы (`record_type = 'review'`), отсортированные устойчиво по ключу `(timestamp_created ASC, recommendationid ASC, timestamp_updated ASC, language ASC, review ASC)`.")
    add("- **Сквозной ключ `row_seq`:** монотонно возрастает от `1` до `14 900 382` без пропусков и дублей.")
    add("")
    add("### 4.2. Контракт чтения батчами (для загрузчика в PostgreSQL на этапе Л3)")
    add("- **Интерфейс чтения:** для минимального и предсказуемого потребления ОЗУ в Л3 рекомендуется итерация по `read_row_group(rg_idx)` (150 групп по 100 000 строк, последняя группа — 382 строки) либо `iter_batches(batch_size=...)` с явной проекцией `columns=[...]` для текущей ветки (`game` vs `review`).")
    add("- **Инкрементальность и чекпоинты:** загрузчик Л3 фиксирует обработанные диапазоны `[row_seq_from, row_seq_to]` (или `rg_idx`) в журнале батчей PostgreSQL. При сбое повторный запуск пропускает уже загруженные группы.")
    add("- **Маршрутизация в батче:** строки с `record_type == 'game'` направляются в ветку загрузки каталога (игнорируя review-колонки), строки с `record_type == 'review'` — в ветку загрузки отзывов (игнорируя catalog-колонки).")
    rg_bench = st["row_group_benchmark"]
    add(f"- **Замечание по памяти PyArrow:** при вызове `ParquetFile.iter_batches(batch_size=200_000)` на всех 72 колонках внутренний ридер PyArrow накапливает словари/буферы в течение жизни объекта `ParquetFile` (пик Arrow-пула до **{st['arrow_pool_peak_mb']} МиБ**, RSS процесса до **{st['process_peak_rss_mb']} МиБ**). В то же время чтение через `read_row_group(rg_idx)` освобождает буферы после каждой группы: пиковая живая память Arrow составила **{rg_bench['max_live_arrow_mb']} МиБ** (первая группа с карточками игр), а после цикла упала до **{rg_bench['after_loop_live_arrow_mb']} МиБ** (время чтения всех {rg_bench['num_row_groups']} групп — **{rg_bench['elapsed_seconds']} с**).")
    add("")

    add("## 5. Результаты верификации и контроль репрезентативности")
    add("")
    add("### 5.1. Автоматические проверки целостности (`verify_unified_parquet.py`)")
    add("")
    add("| Проверка | Результат | Фактические значения |")
    add("|---|---|---|")
    add(f"| Число отзывов в диапазоне 10–20 млн | {'PASS' if checks['reviews_in_10m_20m_range'] else 'FAIL'} | {_fmt_int(cnt['review_rows'])} |")
    add(f"| Соответствие каталога `full` (94 948) | {'PASS' if checks['game_count_matches_full_catalog'] else 'FAIL'} | {_fmt_int(cnt['game_rows'])} |")
    add(f"| Корректность `record_type` (0 аномалий) | {'PASS' if checks['invalid_record_type_zero'] else 'FAIL'} | 0 недопустимых значений |")
    add(f"| `'game'` строго перед `'review'` | {'PASS' if checks['games_strictly_first'] else 'FAIL'} | `game`: 1..{_fmt_int(oi['game_seq_range'][1])}, `review`: {_fmt_int(oi['review_seq_range'][0])}..{_fmt_int(oi['review_seq_range'][1])} |")
    add(f"| Непрерывность `row_seq` 1..N | {'PASS' if checks['row_seq_contiguous_1_to_N'] else 'FAIL'} | Пропусков: {oi['row_seq_gaps']} |")
    add(f"| Сортировка `'game'` по `appid ASC` | {'PASS' if checks['games_sorted_by_appid_asc'] else 'FAIL'} | Нарушений: {oi['game_appid_order_violations']} |")
    add(f"| Монотонность `timestamp_created` у `'review'` | {'PASS' if checks['reviews_sorted_by_timestamp_created_asc'] else 'FAIL'} | Нарушений: {oi['review_timestamp_created_violations']} |")
    add(f"| Изоляция каталога (NULL у `'review'`) | {'PASS' if checks['review_catalog_fields_100pct_null'] else 'FAIL'} | `name`/`release_date`/`price`/`genres` не-NULL = 0 |")
    add(f"| Изоляция отзывов (NULL у `'game'`) | {'PASS' if checks['game_review_fields_100pct_null'] else 'FAIL'} | `recommendationid`/`review`/`voted_up` не-NULL = 0 |")
    add(f"| Полнота потокового чтения PyArrow | {'PASS' if checks['streaming_read_row_count_matches'] else 'FAIL'} | Прочитано {_fmt_int(st['rows_read'])} строк |")
    add("")

    add("### 5.2. Тест потокового чтения батчами (`ParquetFile.iter_batches(batch_size=200_000)` и `read_row_group`)")
    add(f"- **Количество батчей (`iter_batches(200_000)`):** {st['batch_count']} (прочитано {_fmt_int(st['rows_read'])} строк)")
    add(f"- **Общее время чтения (`iter_batches`):** **{st['elapsed_seconds']} с** (скорость ~{_fmt_int(st['throughput_rows_per_sec'])} строк/с)")
    add(f"- **Максимальный размер батча в Arrow:** {st['max_batch_arrow_nbytes_mb']} МиБ (первый батч с карточками игр)")
    add(f"- **Пик памяти Python (`tracemalloc`):** {st['tracemalloc_peak_mb']} МиБ")
    add(f"- **Пик пула Arrow C++ (`iter_batches`):** {st['arrow_pool_peak_mb']} МиБ; **пик RSS процесса (WinAPI):** {st['process_peak_rss_mb']} МиБ (до теста: {st['process_rss_before_mb']} МиБ)")
    add(f"- **Альтернативный проход `read_row_group()` ({rg_bench['num_row_groups']} групп по 100 000 строк):** время **{rg_bench['elapsed_seconds']} с**, пик живой памяти Arrow **{rg_bench['max_live_arrow_mb']} МиБ**, остаток после цикла **{rg_bench['after_loop_live_arrow_mb']} МиБ**.")
    add("")

    add("### 5.3. Сравнение репрезентативности выборки Л2 (14.81 млн) vs исходный датасет Л1 (113.88 млн)")
    add("")
    add("| Метрика | Исходник Л1 (113.88 млн) | Выборка Л2 (14.81 млн) |")
    add("|---|---:|---:|")
    add(f"| Доля положительных оценок (`voted_up = true`) | {rep['l1_positive_pct']:.2f}% | {rep['l2_positive_pct']:.2f}% |")
    add(f"| Доля покупок в Steam (`steam_purchase = true`) | {rep['l1_steam_purchase_pct']:.2f}% | {rep['l2_steam_purchase_pct']:.2f}% |")
    add(f"| Доля «осиротевших» отзывов (нет в `full`) | {rep['l1_orphan_reviews_pct']:.2f}% | {rep['l2_orphan_reviews_pct']:.2f}% ({_fmt_int(rep['orphan_reviews'])} строк, {_fmt_int(rep['orphan_unique_appids'])} `appid`) |")
    add(f"| Дубли по `recommendationid` | {_fmt_int(l1['reviews']['identifiers']['recommendationid']['duplicate_count'])} (0.31%) | {_fmt_int(rep['duplicate_recommendationid_count'])} (0.31%) |")
    add(f"| Максимальная длина текста `review` | {_fmt_int(l1['reviews']['review_text']['max_length_chars'])} симв. | {_fmt_int(rep['max_review_length_chars'])} симв. (отзывов > 50 000 симв.: {rep['reviews_longer_than_50000_chars']}) |")
    add("")

    add("**Распределение по годам (Л2 vs Л1):**")
    add("")
    add("| Год | Отзывов в Л2 | Доля Л2 (%) | Доля Л1 (%) | Положительных Л2 (%) | Положительных Л1 (%) |")
    add("|---:|---:|---:|---:|---:|---:|")
    for y in rep["yearly_comparison"]:
        add(
            f"| {y['year']} | {_fmt_int(y['l2_count'])} | {y['l2_pct']:.2f}% | "
            f"{y['l1_pct']:.2f}% | {y['l2_positive_pct']:.2f}% | {y['l1_positive_pct']:.2f}% |"
        )
    add("")

    add("**Топ-5 языков (Л2 vs Л1):**")
    add("")
    add("| Язык | Отзывов в Л2 | Доля Л2 (%) | Доля Л1 (%) | Положительных Л2 (%) |")
    add("|---|---:|---:|---:|---:|")
    for lg in rep["top5_languages_comparison"]:
        add(
            f"| `{lg['language']}` | {_fmt_int(lg['l2_count'])} | {lg['l2_pct']:.2f}% | "
            f"{lg['l1_pct']:.2f}% | {lg['l2_positive_pct']:.2f}% |"
        )
    add("")

    return "\n".join(lines)


def _set_cell_shading(cell: Any, fill_hex: str) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>')
    tc_pr.append(shd)


def _set_cell_margins(cell: Any, top: int = 80, bottom: int = 80, left: int = 110, right: int = 110) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_mar = OxmlElement("w:tcMar")
    for m_name, val in [("top", top), ("bottom", bottom), ("left", left), ("right", right)]:
        node = OxmlElement(f"w:{m_name}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tc_mar.append(node)
    tc_pr.append(tc_mar)


def _set_repeat_table_header(row: Any) -> None:
    tr_pr = row._tr.get_or_add_trPr()
    tbl_header = OxmlElement("w:tblHeader")
    tr_pr.append(tbl_header)


def _prevent_row_split(row: Any) -> None:
    tr_pr = row._tr.get_or_add_trPr()
    cant_split = OxmlElement("w:cantSplit")
    tr_pr.append(cant_split)


def _set_table_borders(table: Any) -> None:
    tbl_pr = table._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        '<w:top w:val="single" w:sz="6" w:space="0" w:color="B8C4D4"/>'
        '<w:bottom w:val="single" w:sz="8" w:space="0" w:color="1F3864"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="DCE3EC"/>'
        '<w:left w:val="none"/><w:right w:val="none"/><w:insideV w:val="none"/>'
        "</w:tblBorders>"
    )
    tbl_pr.append(borders)


def _add_styled_table(
    doc: Document,
    headers: list[str],
    rows: list[list[str]],
    col_widths_cm: list[float],
    right_align_cols: set[int] | None = None,
    font_size_pt: float = 8.5,
) -> None:
    right_align_cols = right_align_cols or set()
    table = doc.add_table(rows=1 + len(rows), cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    _set_table_borders(table)

    # Header row
    hdr_row = table.rows[0]
    _set_repeat_table_header(hdr_row)
    _prevent_row_split(hdr_row)
    for col_idx, title in enumerate(headers):
        cell = hdr_row.cells[col_idx]
        cell.width = Cm(col_widths_cm[col_idx])
        cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
        _set_cell_shading(cell, "1F3864")
        _set_cell_margins(cell, top=90, bottom=90, left=100, right=100)
        p = cell.paragraphs[0]
        p.paragraph_format.space_before = Pt(0)
        p.paragraph_format.space_after = Pt(0)
        p.alignment = WD_ALIGN_PARAGRAPH.RIGHT if col_idx in right_align_cols else WD_ALIGN_PARAGRAPH.LEFT
        run = p.add_run(title)
        run.bold = True
        run.font.name = "Calibri"
        run.font.size = Pt(font_size_pt)
        run.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)

    # Data rows
    for row_idx, r_data in enumerate(rows):
        row = table.rows[row_idx + 1]
        _prevent_row_split(row)
        bg = "F4F7FB" if row_idx % 2 == 1 else "FFFFFF"
        for col_idx, val in enumerate(r_data):
            cell = row.cells[col_idx]
            cell.width = Cm(col_widths_cm[col_idx])
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            _set_cell_shading(cell, bg)
            _set_cell_margins(cell, top=65, bottom=65, left=100, right=100)
            p = cell.paragraphs[0]
            p.paragraph_format.space_before = Pt(0)
            p.paragraph_format.space_after = Pt(0)
            p.alignment = WD_ALIGN_PARAGRAPH.RIGHT if col_idx in right_align_cols else WD_ALIGN_PARAGRAPH.LEFT
            run = p.add_run(str(val))
            run.font.name = "Calibri"
            run.font.size = Pt(font_size_pt)
            run.font.color.rgb = RGBColor(0x1E, 0x24, 0x2B)

    spacer = doc.add_paragraph()
    spacer.paragraph_format.space_before = Pt(0)
    spacer.paragraph_format.space_after = Pt(4)


def _add_heading(doc: Document, text: str, level: int) -> None:
    p = doc.add_heading(text, level=level)
    p.paragraph_format.space_before = Pt(12 if level == 1 else 9)
    p.paragraph_format.space_after = Pt(4)
    p.paragraph_format.keep_with_next = True
    for run in p.runs:
        run.font.name = "Calibri"
        run.font.color.rgb = RGBColor(0x1F, 0x38, 0x64) if level <= 2 else RGBColor(0x2B, 0x4C, 0x7E)


def _add_bullet(doc: Document, lead: str, body: str) -> None:
    p = doc.add_paragraph(style="List Bullet")
    p.paragraph_format.space_before = Pt(1)
    p.paragraph_format.space_after = Pt(3)
    p.paragraph_format.line_spacing = 1.15
    r1 = p.add_run(lead)
    r1.bold = True
    r1.font.name = "Calibri"
    r1.font.size = Pt(10)
    r2 = p.add_run(body)
    r2.font.name = "Calibri"
    r2.font.size = Pt(10)


def build_docx(l1: dict[str, Any], l2: dict[str, Any]) -> None:
    cnt = l2["counts"]
    oi = l2["order_and_isolation"]
    rep = l2["representativeness"]
    st = l2["streaming_batch_test"]
    checks = l2["checks"]

    doc = Document()

    # Configure page setup (A4, comfortable margins for wide schema table)
    section = doc.sections[0]
    section.page_width = Cm(21.0)
    section.page_height = Cm(29.7)
    section.top_margin = Cm(1.6)
    section.bottom_margin = Cm(1.6)
    section.left_margin = Cm(1.5)
    section.right_margin = Cm(1.5)

    # Normal style
    normal_style = doc.styles["Normal"]
    normal_style.font.name = "Calibri"
    normal_style.font.size = Pt(10)
    normal_style.font.color.rgb = RGBColor(0x1E, 0x24, 0x2B)

    # Title
    title_p = doc.add_paragraph()
    title_p.paragraph_format.space_before = Pt(0)
    title_p.paragraph_format.space_after = Pt(4)
    title_run = title_p.add_run("Спецификация единого входного Parquet-файла (Этап Л2: Steam DWH)")
    title_run.bold = True
    title_run.font.name = "Calibri"
    title_run.font.size = Pt(16)
    title_run.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)

    sub_p = doc.add_paragraph()
    sub_p.paragraph_format.space_after = Pt(8)
    sub_run = sub_p.add_run(
        f"Артефакт: {l2['file_path']}  |  Сборка: scripts/build_unified_parquet.py  |  "
        f"Верификация: {'10/10 проверок пройдено' if l2['all_checks_passed'] else 'ОШИБКА'}"
    )
    sub_run.font.name = "Calibri"
    sub_run.font.size = Pt(9.5)
    sub_run.font.color.rgb = RGBColor(0x4A, 0x55, 0x68)

    # Section 1
    _add_heading(doc, "1. Зафиксированные проектные решения и правила отбора", 1)
    _add_bullet(
        doc,
        "Каталог игр — games_march2025_full.csv (94 948 записей): ",
        "использован полный каталог без предварительного удаления Playtest/серверов (очистка вынесена на слой DDS), чтобы не потерять реальные игры вроде Muse Dash, Blasphemous, Portal и EA SPORTS™ FIFA 23, отфильтрованные в cleaned.",
    )
    _add_bullet(
        doc,
        "Сохранение «осиротевших» отзывов: ",
        "отзывы с отсутствующим в каталоге appid сохранены (без отсечения через INNER JOIN), что сохраняет классические игры Valve (550, 620, 10, 220, 400) и обеспечивает проверку обработки неизвестных AppID в DDS.",
    )
    _add_bullet(
        doc,
        "Детерминированный отбор ~13% отзывов (CAST(recommendationid AS BIGINT) % 100 < 13): ",
        f"отобрано {_fmt_int(cnt['review_rows'])} отзывов ({cnt['sampling_ratio_pct']:.2f}% от исходных 113.88 млн). Такой отбор сохраняет весь временной горизонт 2010–2023 гг., пропорции языков и оценок, а также все версии дубликатов выбранных ID.",
    )
    _add_bullet(
        doc,
        "Дубли recommendationid сохранены на Л2: ",
        f"в выборке присутствует {_fmt_int(rep['duplicate_recommendationid_count'])} дублирующихся идентификаторов отзыва; их дедупликация выполняется на слое DDS.",
    )
    _add_bullet(
        doc,
        "Разреженная схема и строгая типизация (72 колонки): ",
        "записи 'game' и 'review' объединены без размножения карточек игр; исключены __null_dask_index__ и пустая steam_china_location; поля отзывов приведены из double в BIGINT/INTEGER/BOOLEAN/TIMESTAMP (UTC), значения author_last_played <= 0 заменены на NULL. Зафиксирована потеря точности author_steamid (> 2^53) в исходном Parquet.",
    )

    # Section 2
    _add_heading(doc, "2. Итоговые характеристики файла steam_unified.parquet", 1)
    _add_styled_table(
        doc,
        ["Параметр", "Значение"],
        [
            ["Целевой файл", l2["file_path"]],
            ["Размер на диске", f"{l2['file_size_gb']} ГБ / {l2['file_size_gib']} ГиБ ({_fmt_int(l2['file_size_bytes'])} байт)"],
            ["Формат и сжатие", "Apache Parquet, ZSTD (use_dictionary=True)"],
            ["ROW_GROUP_SIZE / число групп", f"100 000 строк / {l2['num_row_groups']} row groups"],
            ["Общее число колонок", f"{l2['column_count']} (4 общих + 46 каталога + 22 отзывов)"],
            ["Общее число строк", _fmt_int(cnt["total_rows"])],
            ["Записей каталога (record_type = 'game')", f"{_fmt_int(cnt['game_rows'])} (row_seq: {_fmt_int(oi['game_seq_range'][0])} .. {_fmt_int(oi['game_seq_range'][1])})"],
            ["Записей отзывов (record_type = 'review')", f"{_fmt_int(cnt['review_rows'])} (row_seq: {_fmt_int(oi['review_seq_range'][0])} .. {_fmt_int(oi['review_seq_range'][1])})"],
        ],
        [6.5, 11.5],
        font_size_pt=9.0,
    )

    # Section 3
    _add_heading(doc, "3. Полная схема единого Parquet (72 колонки)", 1)
    schema_rows = []
    for idx, col in enumerate(l2["schema"], start=1):
        name = col["name"]
        pq_type = col["parquet_type"]
        pg_type, rec_types, desc = COLUMN_METADATA[name]
        schema_rows.append([str(idx), name, pq_type, pg_type, rec_types, desc])

    _add_styled_table(
        doc,
        ["#", "Колонка", "Тип Parquet", "Тип PostgreSQL", "record_type", "Описание"],
        schema_rows,
        [0.9, 3.8, 2.3, 2.7, 2.1, 6.2],
        right_align_cols={0},
        font_size_pt=8.0,
    )

    # Section 4
    _add_heading(doc, "4. Порядок сортировки и контракт чтения батчами для этапа Л3", 1)
    _add_bullet(
        doc,
        "Порядок строк: ",
        "сначала строго все записи каталога (record_type = 'game', row_seq 1..94 948) по appid ASC; затем все отзывы (record_type = 'review', row_seq 94 949..14 900 382), отсортированные устойчиво по (timestamp_created ASC, recommendationid ASC, timestamp_updated ASC, language ASC, review ASC).",
    )
    _add_bullet(
        doc,
        "Интерфейс потокового чтения для Л3: ",
        "pyarrow.parquet.ParquetFile.iter_batches(batch_size=...) или последовательное чтение 150 row groups по 100 000 строк без загрузки файла целиком в ОЗУ.",
    )
    _add_bullet(
        doc,
        "Журнал батчей и идемпотентность: ",
        "загрузчик Л3 фиксирует обработанный диапазон row_seq [from..to] и маршрутизирует строки по record_type ('game' -> загрузка игр первой, 'review' -> загрузка отзывов после игр).",
    )
    rg_bench = st["row_group_benchmark"]
    _add_bullet(
        doc,
        "Замечание по памяти (iter_batches vs read_row_group): ",
        f"первый батч (94 948 игр) занимает {st['max_batch_arrow_nbytes_mb']} МиБ в Arrow. При iter_batches(200_000) на 72 колонках ридер Arrow удерживает буферы до закрытия файла (RSS пик {st['process_peak_rss_mb']} МиБ), тогда как чтение по read_row_group(rg_idx) ({rg_bench['num_row_groups']} групп за {rg_bench['elapsed_seconds']} с) держит пиковую живую память Arrow на уровне {rg_bench['max_live_arrow_mb']} МиБ и сбрасывает её до {rg_bench['after_loop_live_arrow_mb']} МиБ после прохода. Рекомендуется read_row_group + проекция колонок.",
    )

    # Section 5
    _add_heading(doc, "5. Верификация файла и сравнение репрезентативности (Л2 vs Л1)", 1)
    _add_heading(doc, "5.1. Результаты проверок целостности и потокового чтения", 2)
    check_rows = [
        ["Отзывов в диапазоне 10–20 млн", "PASS" if checks["reviews_in_10m_20m_range"] else "FAIL", _fmt_int(cnt["review_rows"])],
        ["Количество 'game' = full (94 948)", "PASS" if checks["game_count_matches_full_catalog"] else "FAIL", _fmt_int(cnt["game_rows"])],
        ["Допустимость значений record_type", "PASS" if checks["invalid_record_type_zero"] else "FAIL", "0 недопустимых строк"],
        ["'game' строго в начале файла", "PASS" if checks["games_strictly_first"] else "FAIL", f"game: 1..{_fmt_int(oi['game_seq_range'][1])}, review: {_fmt_int(oi['review_seq_range'][0])}..{_fmt_int(oi['review_seq_range'][1])}"],
        ["Непрерывность row_seq (1..N)", "PASS" if checks["row_seq_contiguous_1_to_N"] else "FAIL", f"Пропусков: {oi['row_seq_gaps']}"],
        ["Сортировка 'game' по appid ASC", "PASS" if checks["games_sorted_by_appid_asc"] else "FAIL", f"Нарушений: {oi['game_appid_order_violations']}"],
        ["Монотонность timestamp_created ('review')", "PASS" if checks["reviews_sorted_by_timestamp_created_asc"] else "FAIL", f"Нарушений: {oi['review_timestamp_created_violations']}"],
        ["Изоляция полей каталога у 'review'", "PASS" if checks["review_catalog_fields_100pct_null"] else "FAIL", "name, release_date, price, genres = 100% NULL"],
        ["Изоляция полей отзывов у 'game'", "PASS" if checks["game_review_fields_100pct_null"] else "FAIL", "recommendationid, review, voted_up = 100% NULL"],
        ["Потоковое чтение iter_batches(200_000)", "PASS" if checks["streaming_read_row_count_matches"] else "FAIL", f"{st['batch_count']} батчей за {st['elapsed_seconds']} с (RSS пик {st['process_peak_rss_mb']} МиБ, tracemalloc пик {st['tracemalloc_peak_mb']} МиБ)"],
    ]
    _add_styled_table(doc, ["Проверка", "Статус", "Фактический результат"], check_rows, [6.2, 2.0, 9.8], font_size_pt=8.5)

    _add_heading(doc, "5.2. Репрезентативность выборки (Л2 14.81 млн vs Л1 113.88 млн)", 2)
    rep_summary_rows = [
        ["Доля положительных (voted_up = true)", f"{l1['reviews']['sentiment_and_flags']['voted_up_positive_pct']:.2f}%", f"{rep['l2_positive_pct']:.2f}%"],
        ["Доля покупок в Steam", f"{rep['l1_steam_purchase_pct']:.2f}%", f"{rep['l2_steam_purchase_pct']:.2f}%"],
        ["Доля «осиротевших» отзывов", f"{rep['l1_orphan_reviews_pct']:.2f}%", f"{rep['l2_orphan_reviews_pct']:.2f}% ({_fmt_int(rep['orphan_reviews'])})"],
        ["Дубли по recommendationid", f"{_fmt_int(l1['reviews']['identifiers']['recommendationid']['duplicate_count'])} (0.31%)", f"{_fmt_int(rep['duplicate_recommendationid_count'])} (0.31%)"],
        ["Макс. длина review (>50 тыс. симв.)", f"{_fmt_int(l1['reviews']['review_text']['max_length_chars'])}", f"{_fmt_int(rep['max_review_length_chars'])} ({rep['reviews_longer_than_50000_chars']} шт.)"],
    ]
    _add_styled_table(doc, ["Метрика", "Л1 (113.88 млн)", "Л2 (14.81 млн)"], rep_summary_rows, [7.2, 5.4, 5.4], right_align_cols={1, 2}, font_size_pt=8.5)

    yr_rows = [
        [
            str(y["year"]),
            _fmt_int(y["l2_count"]),
            f"{y['l2_pct']:.2f}%",
            f"{y['l1_pct']:.2f}%",
            f"{y['l2_positive_pct']:.2f}%",
            f"{y['l1_positive_pct']:.2f}%",
        ]
        for y in rep["yearly_comparison"]
    ]
    _add_styled_table(
        doc,
        ["Год", "Отзывов Л2", "Доля Л2 (%)", "Доля Л1 (%)", "Позит. Л2 (%)", "Позит. Л1 (%)"],
        yr_rows,
        [2.0, 3.6, 3.1, 3.1, 3.1, 3.1],
        right_align_cols={0, 1, 2, 3, 4, 5},
        font_size_pt=8.5,
    )

    lang_rows = [
        [lg["language"], _fmt_int(lg["l2_count"]), f"{lg['l2_pct']:.2f}%", f"{lg['l1_pct']:.2f}%", f"{lg['l2_positive_pct']:.2f}%"]
        for lg in rep["top5_languages_comparison"]
    ]
    _add_styled_table(
        doc,
        ["Язык (Топ-5)", "Отзывов Л2", "Доля Л2 (%)", "Доля Л1 (%)", "Позит. Л2 (%)"],
        lang_rows,
        [4.0, 3.8, 3.4, 3.4, 3.4],
        right_align_cols={1, 2, 3, 4},
        font_size_pt=8.5,
    )

    DOCX_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    doc.save(DOCX_OUTPUT_PATH)


def main() -> None:
    l1 = json.loads(L1_METRICS_PATH.read_text(encoding="utf-8"))
    l2 = json.loads(L2_METRICS_PATH.read_text(encoding="utf-8"))

    md_text = build_markdown(l1, l2)
    MD_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    MD_OUTPUT_PATH.write_text(md_text, encoding="utf-8")
    build_docx(l1, l2)
    print(f"Generated:\n - {MD_OUTPUT_PATH}\n - {DOCX_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
