"""Generate docs/N1_ddl_spec.md and docs/N1_ddl_spec.docx (Stage N1: Steam DWH).

Документ описывает DDL хранилища: решения по слоям, состав объектов,
карту полей Parquet -> RAW -> ODS -> DDS, проверки и контракты для Л3/К3.
Формат повторяет документы Л1/Л2 (тот же стиль docx и структура разделов).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from docx import Document
from docx.enum.table import WD_ALIGN_VERTICAL, WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Cm, Pt, RGBColor

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MD_OUTPUT_PATH = PROJECT_ROOT / "docs" / "N1_ddl_spec.md"
DOCX_OUTPUT_PATH = PROJECT_ROOT / "docs" / "N1_ddl_spec.docx"

TITLE = "Спецификация DDL хранилища Steam DWH (Этап Н1)"
SUBTITLE = (
    "Артефакты: docker-compose.yml, sql/00_init.sql, 10_raw.sql, 20_ods.sql, 30_dds.sql, 40_dm.sql  |  "
    "Проверка: контейнер healthy, 21 таблица, 72/72 колонки Parquet"
)

DECISIONS: list[tuple[str, str]] = [
    (
        "Четыре слоя с разными контрактами: ",
        "RAW хранит данные как есть, ODS типизирует, DDS интегрирует и дедуплицирует, "
        "DM агрегирует в звёзды. Любой слой можно пересобрать из предыдущего.",
    ),
    (
        "RAW — одна таблица-зеркало Parquet: ",
        "72 бизнес-колонки плюс load_id, loaded_at и source_file. Все бизнес-поля TEXT: "
        "RAW не падает на формате и не теряет строки, типизация вынесена в ODS.",
    ),
    (
        "ODS разделён по типу записи: ",
        "ods.games (PK appid) и ods.reviews (PK row_seq). Дубли recommendationid "
        "(46 063 в выборке Л2) сохраняются: дедупликация — правило DDS, а не ODS.",
    ),
    (
        "DDS — нормализованная модель 3НФ (10 таблиц): ",
        "игры, отзывы, разработчики, издатели, жанры, теги и связи M:N. История SCD2 "
        "не создаётся: в источнике нет истории изменений каталога (требование Н2).",
    ),
    (
        "Правило дедупликации отзывов: ",
        "ROW_NUMBER() OVER (PARTITION BY recommendationid ORDER BY updated_at DESC NULLS LAST, "
        "created_at DESC) = 1. Правило требует подтверждения на этапе К2.",
    ),
    (
        "«Осиротевшие» appid не теряются: ",
        "для appid из отзывов, отсутствующих в каталоге, создаётся заглушка dds.game "
        "с is_catalog = false и названием из поля game отзыва.",
    ),
    (
        "Разбор Python-структур: ",
        "developers, publishers и genres раскладываются в M:N-справочники; tags — в dds.tag "
        "с весом голосов; пустой tags '[]' трактуется как пустой словарь, а не ошибка.",
    ),
    (
        "DM — две звезды: ",
        "рынок (игра × дата снимка каталога) и отзывы (дата × игра × язык). Мост "
        "bridge_game_genre предотвращает удвоение итогов у игр с несколькими жанрами.",
    ),
    (
        "Права по принципу минимальных привилегий: ",
        "steam — владелец и миграции, steam_loader — запись во все слои, steam_bi — "
        "только SELECT на схему dm.",
    ),
    (
        "Порт 5433 и том baraban_pgdata: ",
        "локальный PostgreSQL 18 занимает 5432; SQL-файлы применяются автоматически "
        "только при первом создании тома.",
    ),
]

ENV_ROWS: list[list[str]] = [
    ["СУБД", "PostgreSQL 17 (образ postgres:17-alpine)"],
    ["Контейнер", "baraban-postgres, restart: unless-stopped"],
    ["Порт", "5433 -> 5432 (5432 занят локальным PostgreSQL 18)"],
    ["База данных", "steam_dwh, владелец steam"],
    ["Том", "baraban_pgdata"],
    ["Init-скрипты", "sql/00_init.sql, 10_raw.sql, 20_ods.sql, 30_dds.sql, 40_dm.sql (5 файлов)"],
    ["Схемы", "raw, ods, dds, dm"],
    ["Таблиц", "21 (1 RAW + 2 ODS + 10 DDS + 8 DM)"],
    ["Роли", "steam_loader, steam_bi (+ владелец steam)"],
    ["Колонок RAW", "75 (72 колонки Parquet + load_id, loaded_at, source_file)"],
    ["Календарь dm.dim_date", "9 973 дня (2003-09-12 .. 2030-12-31)"],
    ["Ценовые сегменты", "6 (free, 0-5, 5-10, 10-20, 20-50, 50+)"],
]

ARCH_ROWS: list[list[str]] = [
    ["raw", "строка Parquet (row_seq)", "steam_loader", "steam_loader", "72 колонки как TEXT + тех. поля"],
    ["ods", "appid / row_seq", "steam_loader", "steam_loader", "типизация, дубли сохранены"],
    ["dds", "бизнес-ключи (appid, recommendationid)", "steam_loader", "steam_loader", "3НФ, дедупликация, M:N"],
    ["dm", "звёзды (игра × дата, дата × игра × язык)", "steam_loader", "steam_bi", "витрины для BI"],
]

OBJECT_ROWS: list[list[str]] = [
    ["RAW", "raw.steam_unified", "row_seq", "Сырые game/review в одной таблице, все бизнес-поля TEXT"],
    ["ODS", "ods.games", "appid", "Типизированный каталог игр (94 948 строк)"],
    ["ODS", "ods.reviews", "row_seq", "Типизированные отзывы (14 805 434 строки, дубли сохранены)"],
    ["DDS", "dds.game", "appid", "Каталог + заглушки для осиротевших appid (is_catalog = false)"],
    ["DDS", "dds.review", "recommendationid", "Отзывы после дедупликации по updated_at/created_at"],
    ["DDS", "dds.developer", "developer_id", "Справочник разработчиков (UNIQUE name)"],
    ["DDS", "dds.game_developer", "appid × developer_id", "Связь M:N игры и разработчики"],
    ["DDS", "dds.publisher", "publisher_id", "Справочник издателей (UNIQUE name)"],
    ["DDS", "dds.game_publisher", "appid × publisher_id", "Связь M:N игры и издатели"],
    ["DDS", "dds.genre", "genre_id", "Справочник жанров (UNIQUE name)"],
    ["DDS", "dds.game_genre", "appid × genre_id", "Связь M:N игры и жанры"],
    ["DDS", "dds.tag", "tag_id", "Справочник тегов (UNIQUE name)"],
    ["DDS", "dds.game_tag", "appid × tag_id", "Связь M:N игры и теги + вес голосов"],
    ["DM", "dm.dim_date", "date_key (YYYYMMDD)", "Календарь, заполняется dm.fill_dim_date()"],
    ["DM", "dm.dim_price_segment", "price_segment_key", "6 ценовых сегментов, засеяны при инициализации"],
    ["DM", "dm.dim_game", "game_key / appid", "Измерение игр: appid -> суррогатный ключ"],
    ["DM", "dm.dim_genre", "genre_key", "Измерение жанров для витрины рынка"],
    ["DM", "dm.dim_language", "language_key", "Измерение языков отзывов"],
    ["DM", "dm.bridge_game_genre", "game_key × genre_key", "Мост M:N, защита от удвоения итогов"],
    ["DM", "dm.fact_market_snapshot", "game_key × snapshot_date_key", "Снимок рынка: цена, владельцы, оценки, онлайн"],
    ["DM", "dm.fact_review_daily", "date_key × game_key × language_key", "Динамика отзывов: счётчики, playtime, голоса"],
]

# (колонка Parquet, тип RAW, тип ODS, куда попадает в DDS, примечание)
COLUMN_MAP: list[tuple[str, str, str, str, str]] = [
    ("row_seq", "BIGINT", "BIGINT", "—", "Сквозной номер строки Parquet; ключ возобновления загрузки"),
    ("record_type", "TEXT", "—", "—", "game/review; определяет ветку загрузки"),
    ("appid", "TEXT", "INTEGER", "game.appid / review.appid", "Общий ключ связи; в отзывах может отсутствовать в каталоге"),
    ("event_ts", "TEXT", "TIMESTAMP", "game.release_date / review.created_at", "Унифицированная метка: релиз игры или дата отзыва"),
    ("name", "TEXT", "TEXT", "game.name", "Название игры в каталоге"),
    ("release_date", "TEXT", "DATE", "game.release_date", "Дата релиза"),
    ("required_age", "TEXT", "INTEGER", "game.required_age", "Возрастной рейтинг"),
    ("price", "TEXT", "NUMERIC(10,2)", "game.price", "Цена в USD, 0.0 для бесплатных"),
    ("dlc_count", "TEXT", "INTEGER", "game.dlc_count", "Количество DLC"),
    ("detailed_description", "TEXT", "TEXT", "game.detailed_description", "Подробное описание (HTML/текст)"),
    ("about_the_game", "TEXT", "TEXT", "game.about_the_game", "Раздел «Об игре»"),
    ("short_description", "TEXT", "TEXT", "game.short_description", "Краткое описание"),
    ("reviews", "TEXT", "TEXT", "game.press_reviews", "Цитаты прессы; переименовано, чтобы не путать с отзывами"),
    ("header_image", "TEXT", "TEXT", "game.header_image", "URL обложки"),
    ("website", "TEXT", "TEXT", "game.website", "Официальный сайт"),
    ("support_url", "TEXT", "TEXT", "game.support_url", "URL поддержки"),
    ("support_email", "TEXT", "TEXT", "game.support_email", "Email поддержки"),
    ("windows", "TEXT", "BOOLEAN", "game.is_windows", "Поддержка Windows"),
    ("mac", "TEXT", "BOOLEAN", "game.is_mac", "Поддержка macOS"),
    ("linux", "TEXT", "BOOLEAN", "game.is_linux", "Поддержка Linux"),
    ("metacritic_score", "TEXT", "INTEGER", "game.metacritic_score", "Оценка Metacritic (0 при отсутствии)"),
    ("metacritic_url", "TEXT", "TEXT", "game.metacritic_url", "URL страницы Metacritic"),
    ("achievements", "TEXT", "INTEGER", "game.achievements", "Количество достижений"),
    ("recommendations", "TEXT", "INTEGER", "game.recommendations", "Счётчик рекомендаций каталога"),
    ("notes", "TEXT", "TEXT", "game.notes", "Предупреждения о контенте"),
    ("supported_languages", "TEXT", "TEXT", "game.supported_languages", "Языки интерфейса (Python-список)"),
    ("full_audio_languages", "TEXT", "TEXT", "game.full_audio_languages", "Языки озвучки (Python-список)"),
    ("packages", "TEXT", "TEXT", "game.packages", "Пакеты/издания и цены"),
    ("developers", "TEXT", "TEXT", "dds.developer + dds.game_developer", "Python-список разбирается в M:N"),
    ("publishers", "TEXT", "TEXT", "dds.publisher + dds.game_publisher", "Python-список разбирается в M:N"),
    ("categories", "TEXT", "TEXT", "game.categories", "Категории/функции Steam"),
    ("genres", "TEXT", "TEXT", "dds.genre + dds.game_genre", "Python-список разбирается в M:N"),
    ("screenshots", "TEXT", "TEXT", "game.screenshots", "URL скриншотов"),
    ("movies", "TEXT", "TEXT", "game.movies", "URL трейлеров"),
    ("user_score", "TEXT", "INTEGER", "game.user_score", "Пользовательский рейтинг"),
    ("score_rank", "TEXT", "DOUBLE PRECISION", "game.score_rank", "Ранг оценки (99.96% NULL)"),
    ("positive", "TEXT", "INTEGER", "game.positive", "Положительные отзывы в каталоге"),
    ("negative", "TEXT", "INTEGER", "game.negative", "Отрицательные отзывы в каталоге"),
    ("estimated_owners", "TEXT", "VARCHAR(64)", "game.estimated_owners_raw (+min/max)", "Строка 'min - max' разбирается на две границы"),
    ("average_playtime_forever", "TEXT", "INTEGER", "game.average_playtime_forever", "Среднее время за всё время, минуты"),
    ("average_playtime_2weeks", "TEXT", "INTEGER", "game.average_playtime_2weeks", "Среднее время за 2 недели, минуты"),
    ("median_playtime_forever", "TEXT", "INTEGER", "game.median_playtime_forever", "Медианное время за всё время, минуты"),
    ("median_playtime_2weeks", "TEXT", "INTEGER", "game.median_playtime_2weeks", "Медианное время за 2 недели, минуты"),
    ("discount", "TEXT", "INTEGER", "game.discount", "Скидка 0..100%"),
    ("peak_ccu", "TEXT", "INTEGER", "game.peak_ccu", "Пиковый одновременный онлайн"),
    ("tags", "TEXT", "TEXT", "dds.tag + dds.game_tag", "Python-dict; пустое '[]' трактуется как {}"),
    ("pct_pos_total", "TEXT", "INTEGER", "game.pct_pos_total", "Процент положительных за всё время"),
    ("num_reviews_total", "TEXT", "INTEGER", "game.num_reviews_total", "Всего отзывов в каталоге"),
    ("pct_pos_recent", "TEXT", "INTEGER", "game.pct_pos_recent", "Процент положительных недавних"),
    ("num_reviews_recent", "TEXT", "INTEGER", "game.num_reviews_recent", "Недавних отзывов в каталоге"),
    ("recommendationid", "TEXT", "BIGINT", "review.recommendationid (PK)", "Дедупликация: 46 063 дубля в выборке Л2"),
    ("game", "TEXT", "TEXT", "review.game_name_raw", "Fallback-название для осиротевших appid"),
    ("author_steamid", "TEXT", "BIGINT", "review.author_steamid", "Точность потеряна в источнике (double > 2^53)"),
    ("author_num_games_owned", "TEXT", "INTEGER", "review.author_num_games_owned", "Игр на аккаунте автора"),
    ("author_num_reviews", "TEXT", "INTEGER", "review.author_num_reviews", "Отзывов у автора"),
    ("author_playtime_forever", "TEXT", "INTEGER", "review.author_playtime_forever", "Время автора в игре, минуты"),
    ("author_playtime_last_two_weeks", "TEXT", "INTEGER", "review.author_playtime_last_two_weeks", "Время за 2 недели, минуты"),
    ("author_playtime_at_review", "TEXT", "INTEGER", "review.author_playtime_at_review", "Время на момент отзыва, минуты"),
    ("author_last_played", "TEXT", "TIMESTAMP", "review.author_last_played", "Последний запуск; <= 0 заменено на NULL"),
    ("language", "TEXT", "VARCHAR(32)", "review.language", "Язык отзыва"),
    ("review", "TEXT", "TEXT", "review.review_text", "Полный текст отзыва"),
    ("timestamp_created", "TEXT", "TIMESTAMP", "review.created_at", "Дата создания отзыва (UTC)"),
    ("timestamp_updated", "TEXT", "TIMESTAMP", "review.updated_at", "Дата редактирования (UTC)"),
    ("voted_up", "TEXT", "BOOLEAN", "review.voted_up", "true — рекомендую, false — нет"),
    ("votes_up", "TEXT", "INTEGER", "review.votes_up", "Голоса «Полезно»"),
    ("votes_funny", "TEXT", "BIGINT", "review.votes_funny", "Голоса «Забавно»"),
    ("weighted_vote_score", "TEXT", "DOUBLE PRECISION", "review.weighted_vote_score", "Взвешенный рейтинг полезности"),
    ("comment_count", "TEXT", "BIGINT", "review.comment_count", "Комментарии к отзыву"),
    ("steam_purchase", "TEXT", "BOOLEAN", "review.steam_purchase", "Куплена напрямую в Steam"),
    ("received_for_free", "TEXT", "BOOLEAN", "review.received_for_free", "Получена бесплатно"),
    ("written_during_early_access", "TEXT", "BOOLEAN", "review.written_during_early_access", "Написана в раннем доступе"),
    ("hidden_in_steam_china", "TEXT", "BOOLEAN", "review.hidden_in_steam_china", "Скрыта в Steam China"),
]

CHECK_ROWS: list[list[str]] = [
    ["Валидность docker-compose.yml", "PASS", "docker compose config -q — без ошибок"],
    ["Запуск контейнера", "PASS", "baraban-postgres: Up (healthy)"],
    ["Ошибки в логах инициализации", "PASS", "0 совпадений ERROR/FATAL/syntax error"],
    ["Создание схем", "PASS", "4 схемы: raw, ods, dds, dm"],
    ["Количество таблиц", "PASS", "21 (1 + 2 + 10 + 8)"],
    ["Колонки raw.steam_unified", "PASS", "72/72 колонки Parquet совпали по именам + 3 технических"],
    ["Роли и права", "PASS", "steam_loader пишет в RAW, steam_bi читает dm"],
    ["Запрет BI на слой DDS", "PASS", "permission denied for schema dds"],
    ["Заполнение dm.dim_date", "PASS", "9 973 строки"],
    ["Ценовые сегменты", "PASS", "6 строк"],
    ["INSERT/DELETE в RAW под steam_loader", "PASS", "выполнены и откатаны"],
]

CONTRACT_BULLETS: list[tuple[str, str]] = [
    (
        "Запуск среды: ",
        "docker compose up -d; проверка docker compose ps; логи docker compose logs postgres. "
        "Повторный запуск не переприменяет SQL, пока существует том.",
    ),
    (
        "Подключение из pgAdmin: ",
        "host localhost, port 5433, database steam_dwh, user steam / steam_dev_password. "
        "Для загрузчика — steam_loader / loader_dev_password, для BI — steam_bi / bi_dev_password.",
    ),
    (
        "Полный сброс: ",
        "docker compose down -v && docker compose up -d. Команда удаляет том и применяет "
        "все init-скрипты заново.",
    ),
    (
        "Контракт для Л3: ",
        "COPY в raw.steam_unified с обязательным load_id; маршрутизация по record_type "
        "(game раньше review); чекпоинт по row_seq; повторный запуск пакета не должен создавать дубли.",
    ),
    (
        "Контракт для Н3: ",
        "ODS -> DDS: дедупликация recommendationid, разбор Python-списков и tags, "
        "заглушки dds.game для осиротевших appid, разбор estimated_owners на min/max.",
    ),
    (
        "Контракт для К3/К4: ",
        "витрины dm.fact_market_snapshot и dm.fact_review_daily; итоги по жанрам считать "
        "только через bridge_game_genre и COUNT(DISTINCT game_key).",
    ),
    (
        "Контракт для Н5: ",
        "индексы и партиционирование dds.review/fact_review_daily настраиваются после "
        "первого полного батча по результатам EXPLAIN ANALYZE.",
    ),
]

OPEN_QUESTIONS: list[tuple[str, str]] = [
    (
        "К2: 3НФ или Data Vault. ",
        "Текущая версия DDS — 3НФ. Если Кирилл выберет Data Vault, заменяются только "
        "dds-таблицы, контракты dm.* сохраняются.",
    ),
    (
        "Правило дедупликации recommendationid. ",
        "Сейчас приоритет updated_at DESC NULLS LAST, затем created_at DESC. "
        "Нужно подтвердить и при необходимости добавить tie-breaker по row_seq.",
    ),
    (
        "Имя осиротевшей игры. ",
        "Сейчас fallback из поля game отзыва. Альтернатива — 'Unknown'; решение влияет на BI-фильтры.",
    ),
    (
        "Границы ценовых сегментов. ",
        "free, 0-5, 5-10, 10-20, 20-50, 50+ — согласовать с метриками К1 и спецификацией витрины К3.",
    ),
    (
        "Дата снимка каталога. ",
        "Для snapshot_date_key нужна точная дата сбора каталога (март 2025) — уточнить у Льва.",
    ),
    (
        "Партиционирование. ",
        "Партиционировать ли dds.review и dm.fact_review_daily по годам created_at — "
        "решить после первого батча и замеров Н5.",
    ),
    (
        "Пароли ролей. ",
        "loader_dev_password и bi_dev_password — только для локальной разработки; "
        "перед защитой вынести в секреты.",
    ),
]


def _md_table(headers: list[str], rows: list[list[str]]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |"]
    lines.append("|" + "|".join(["---"] * len(headers)) + "|")
    for row in rows:
        safe = [str(cell).replace("|", "\\|") for cell in row]
        lines.append("| " + " | ".join(safe) + " |")
    return lines


def build_markdown() -> str:
    lines: list[str] = [f"# {TITLE}", "", f"*{SUBTITLE}*", ""]

    lines += ["## 1. Зафиксированные проектные решения", ""]
    for lead, body in DECISIONS:
        lines.append(f"- **{lead.strip()}** {body}")
    lines.append("")

    lines += ["## 2. Характеристики среды", ""]
    lines += _md_table(["Параметр", "Значение"], ENV_ROWS)
    lines.append("")

    lines += ["## 3. Архитектура слоёв", ""]
    lines += _md_table(["Слой", "Гранулярность", "Пишет", "Читает", "Содержимое"], ARCH_ROWS)
    lines.append("")

    lines += ["## 4. Состав объектов (21 таблица)", ""]
    lines += _md_table(["Слой", "Объект", "Ключ / зерно", "Назначение"], OBJECT_ROWS)
    lines.append("")

    lines += ["## 5. Карта полей Parquet -> RAW -> ODS -> DDS", ""]
    col_rows = [
        [str(i), name, raw, ods, dds, note]
        for i, (name, raw, ods, dds, note) in enumerate(COLUMN_MAP, start=1)
    ]
    lines += _md_table(["#", "Колонка Parquet", "RAW", "ODS", "DDS", "Примечание"], col_rows)
    lines.append("")

    lines += ["## 6. Проверка DDL", ""]
    lines += _md_table(["Проверка", "Статус", "Результат"], CHECK_ROWS)
    lines.append("")

    lines += ["## 7. Запуск, подключение и контракты для смежных этапов", ""]
    for lead, body in CONTRACT_BULLETS:
        lines.append(f"- **{lead.strip()}** {body}")
    lines.append("")

    lines += ["## 8. Открытые вопросы для согласования", ""]
    for lead, body in OPEN_QUESTIONS:
        lines.append(f"- **{lead.strip()}** {body}")
    lines.append("")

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


def build_docx() -> None:
    doc = Document()

    section = doc.sections[0]
    section.page_width = Cm(21.0)
    section.page_height = Cm(29.7)
    section.top_margin = Cm(1.6)
    section.bottom_margin = Cm(1.6)
    section.left_margin = Cm(1.5)
    section.right_margin = Cm(1.5)

    normal_style = doc.styles["Normal"]
    normal_style.font.name = "Calibri"
    normal_style.font.size = Pt(10)
    normal_style.font.color.rgb = RGBColor(0x1E, 0x24, 0x2B)

    title_p = doc.add_paragraph()
    title_p.paragraph_format.space_before = Pt(0)
    title_p.paragraph_format.space_after = Pt(4)
    title_run = title_p.add_run(TITLE)
    title_run.bold = True
    title_run.font.name = "Calibri"
    title_run.font.size = Pt(16)
    title_run.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)

    sub_p = doc.add_paragraph()
    sub_p.paragraph_format.space_after = Pt(8)
    sub_run = sub_p.add_run(SUBTITLE)
    sub_run.font.name = "Calibri"
    sub_run.font.size = Pt(9.5)
    sub_run.font.color.rgb = RGBColor(0x4A, 0x55, 0x68)

    _add_heading(doc, "1. Зафиксированные проектные решения", 1)
    for lead, body in DECISIONS:
        _add_bullet(doc, lead, body)

    _add_heading(doc, "2. Характеристики среды", 1)
    _add_styled_table(doc, ["Параметр", "Значение"], ENV_ROWS, [6.5, 11.5], font_size_pt=9.0)

    _add_heading(doc, "3. Архитектура слоёв", 1)
    _add_styled_table(
        doc,
        ["Слой", "Гранулярность", "Пишет", "Читает", "Содержимое"],
        ARCH_ROWS,
        [1.4, 4.4, 3.2, 3.0, 5.0],
        font_size_pt=8.5,
    )

    _add_heading(doc, "4. Состав объектов (21 таблица)", 1)
    _add_styled_table(
        doc,
        ["Слой", "Объект", "Ключ / зерно", "Назначение"],
        OBJECT_ROWS,
        [1.3, 5.4, 4.3, 7.0],
        font_size_pt=8.5,
    )

    _add_heading(doc, "5. Карта полей Parquet -> RAW -> ODS -> DDS", 1)
    col_rows = [
        [str(i), name, raw, ods, dds, note]
        for i, (name, raw, ods, dds, note) in enumerate(COLUMN_MAP, start=1)
    ]
    _add_styled_table(
        doc,
        ["#", "Колонка Parquet", "RAW", "ODS", "DDS", "Примечание"],
        col_rows,
        [0.8, 3.4, 1.8, 2.7, 3.6, 5.7],
        right_align_cols={0},
        font_size_pt=7.5,
    )

    _add_heading(doc, "6. Проверка DDL", 1)
    _add_styled_table(doc, ["Проверка", "Статус", "Результат"], CHECK_ROWS, [6.2, 2.0, 9.8], font_size_pt=8.5)

    _add_heading(doc, "7. Запуск, подключение и контракты для смежных этапов", 1)
    for lead, body in CONTRACT_BULLETS:
        _add_bullet(doc, lead, body)

    _add_heading(doc, "8. Открытые вопросы для согласования", 1)
    for lead, body in OPEN_QUESTIONS:
        _add_bullet(doc, lead, body)

    DOCX_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    doc.save(DOCX_OUTPUT_PATH)


def main() -> None:
    MD_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    MD_OUTPUT_PATH.write_text(build_markdown(), encoding="utf-8")
    build_docx()
    print(f"Generated:\n - {MD_OUTPUT_PATH}\n - {DOCX_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
