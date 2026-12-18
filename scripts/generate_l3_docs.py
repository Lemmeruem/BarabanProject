"""Generate docs/L3_loader_spec.md and formatted docs/L3_loader_spec.docx."""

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
METRICS_PATH = PROJECT_ROOT / "docs" / "L3_loader_metrics.json"
MD_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L3_loader_spec.md"
DOCX_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L3_loader_spec.docx"


def _fmt_int(val: int | float | None) -> str:
    if val is None:
        return "—"
    return f"{int(val):,}".replace(",", " ")


def build_markdown(m: dict[str, Any]) -> str:
    perf = m["performance"]
    checks = m["checks"]
    c3 = m["counts_after_3_batches"]
    cr = m["counts_after_replay"]
    cf = m["counts_after_failed_batch"]
    crec = m["counts_after_recovery"]
    lines: list[str] = []
    add = lines.append

    add("# Спецификация пакетного загрузчика RAW/ODS (Этап Л3: Steam DWH)")
    add("")
    add(f"- **Дата проверки:** {m['generated_at_utc']}")
    add("- **Скрипт загрузчика:** `scripts/load_raw_ods.py`")
    add("- **Скрипт автотестов:** `scripts/verify_l3_loader.py`")
    add("- **Дополнительный DDL:** `sql/15_etl_batch_log.sql` (`raw.load_batch`)")
    add(f"- **Статус автотестов:** **{'11/11 ПРОЙДЕНО' if m['all_checks_passed'] else 'ЕСТЬ ОШИБКИ'}**")
    add("")

    add("## 1. Аудит контракта с DDL Никиты и моделями команды")
    add("")
    add("Перед запуском загрузчика выполнена автоматическая сверка `data/processed/steam_unified.parquet` (72 колонки) с файлами `sql/00_init.sql`, `sql/10_raw.sql`, `sql/20_ods.sql`, `docker-compose.yml` и `docs/N1_ddl_spec.md`:")
    add("")
    add("| Объект | Колонок | Результат сверки |")
    add("|---|---:|---|")
    add("| `raw.steam_unified` | 75 | **Полное совпадение:** 72/72 колонок Parquet (все `TEXT`, `row_seq BIGINT`, `record_type TEXT`) + 3 технических поля (`load_id`, `loaded_at`, `source_file`) |")
    add("| `ods.games` | 51 | **Полное совпадение:** `row_seq`, `appid` (PK), 46 колонок каталога, `event_ts`, `load_id`, `loaded_at`. Переполнений `INTEGER` и `NUMERIC(10,2)` нет (`price` 0.00..999.98) |")
    add("| `ods.reviews` | 27 | **Полное совпадение:** `row_seq` (PK), `recommendationid`, `appid`, 20 полей отзыва, `event_ts`, `load_id`, `loaded_at`. `BIGINT` сохранён для `recommendationid`, `author_steamid`, `votes_funny`, `comment_count`, `row_seq` |")
    add("| `raw.load_batch` | 16 | **Добавлено в `sql/15_etl_batch_log.sql`:** в `sql/10_raw.sql` была ссылка на `raw.load_batch` в комментарии к `load_id`, но самой таблицы в DDL не было |")
    add("")
    add("**Замечания и рекомендации для Никиты (без изменения существующих SQL-файлов):**")
    add("1. Включите `sql/15_etl_batch_log.sql` в общий набор init-скриптов (он уже подхватывается в `docker-compose.yml` по алфавиту между `10_raw.sql` и `20_ods.sql`).")
    add("2. В `sql/10_raw.sql` намеренно нет индексов на `raw.steam_unified` ради скорости `COPY`. На пробном объёме (300–400 тыс. строк) это не мешает, но для массового `replay` на полном объёме 14.9 млн строк рекомендуется на этапе Н5 рассмотреть индекс по `(row_seq)` или `(load_id)` (либо партиционирование).")
    add("3. В `N1_ddl_spec.md` указан 21 объект (в БД с учётом `sql/50_market.sql` Кирилла и `sql/15_etl_batch_log.sql` создано **23 базовых таблицы**: `raw`: 2, `ods`: 2, `dds`: 10, `dm`: 9).")
    add("4. При загрузке `ods.reviews` заметно влияние индексов `ix_ods_reviews_*` и сброса WAL на Docker Desktop Windows — при полном прогоне 14.9 млн строк (Н5) может быть выгодно снимать вторичные индексы перед массовым `COPY` и пересоздавать после.")
    add("5. Роль `steam_loader` работает корректно по принципу минимальных привилегий (`SELECT/INSERT/UPDATE/DELETE` на `raw.load_batch`, `raw.steam_unified`, `ods.games`, `ods.reviews`, `USAGE/SELECT` на sequence). Сброс `TRUNCATE ... RESTART IDENTITY` в автотестах выполняется владельцем `steam`.")
    add("")

    add("## 2. Архитектура загрузчика и журнал пакетов")
    add("")
    add("### 2.1. Ключевые инженерные решения")
    add("- **Потоковое чтение Parquet:** `pyarrow.parquet.ParquetFile.read_row_group()` по одной группе (100 000 строк) с последующим `release_unused()`, без загрузки всего 2.684 ГиБ файла в ОЗУ.")
    add("- **Быстрая запись через PostgreSQL COPY:** `psycopg` v3 (`cursor.copy(\"COPY ... FROM STDIN\")` в текстовом протоколе), без построчных `INSERT`.")
    add("- **Обработка смешанной группы 0:** первая row group (`row_seq` 1..100 000) содержит `94 948` записей `'game'` и `5 052` записей `'review'`. Загрузчик фильтрует через PyArrow (`pc.equal(record_type, ...)`) и маршрутизирует `'game'` -> `ods.games` строго до `'review'` -> `ods.reviews`, при этом все строки зеркально пишутся в `raw.steam_unified`.")
    add("- **Очистка спецсимволов:** `psycopg` v3 безопасно экранирует переводы строк, табы, кавычки и Unicode; NUL-байты (`\\x00`), запрещённые в PostgreSQL `TEXT`, удаляются функцией `_sanitize_str()` с подсчётом в `raw.load_batch.nul_bytes_replaced`.")
    add("- **Атомарность и журнал пакетов:**")
    add("  1. В отдельной короткой транзакции создаётся запись `raw.load_batch` со статусом `running` (`RETURNING batch_id`).")
    add("  2. В основной транзакции выполняются (при `replay` — предварительный `DELETE ... WHERE row_seq BETWEEN ...`), `COPY` в `raw.steam_unified`, `ods.games`, `ods.reviews`, затем обновление `status='success'`, `finished_at=clock_timestamp()` и `COMMIT`.")
    add("  3. При любом сбое основная транзакция откатывается (`ROLLBACK`, 0 частично записанных строк), а отдельным `COMMIT` фиксируется `status='failed'` и текст `error_message`.")
    add("  4. Режим `--mode next` ищет `MAX(rg_to)` среди `status = 'success'`, поэтому после сбоя следующий запуск автоматически повторяет упавший пакет.")
    add("")

    add("### 2.2. Схема журнала пакетов (`raw.load_batch`)")
    add("")
    add("| Колонка | Тип | Описание |")
    add("|---|---|---|")
    add("| `batch_id` | `BIGSERIAL PRIMARY KEY` | ID пакета (пишется в `load_id` всех целевых таблиц) |")
    add("| `source_file` | `TEXT NOT NULL` | Относительный путь к Parquet-файлу |")
    add("| `rg_from`, `rg_to` | `INTEGER NOT NULL` | Диапазон row groups (включительно, 0-based) |")
    add("| `row_seq_from`, `row_seq_to` | `BIGINT NOT NULL` | Диапазон сквозных номеров `row_seq` |")
    add("| `status` | `VARCHAR(16) NOT NULL` | `running` / `success` / `failed` (с `CHECK`) |")
    add("| `is_replay` | `BOOLEAN NOT NULL` | `true`, если пакет запущен в режиме повтора |")
    add("| `started_at`, `finished_at` | `TIMESTAMPTZ` | Время старта и завершения (`clock_timestamp()`) |")
    add("| `duration_sec` | `DOUBLE PRECISION` | Длительность обработки пакета в секундах |")
    add("| `rows_read`, `rows_games`, `rows_reviews` | `BIGINT` | Счётчики прочитанных и распределённых строк |")
    add("| `nul_bytes_replaced` | `BIGINT` | Число заменённых `\\x00` при сериализации |")
    add("| `error_message` | `TEXT` | Сообщение об ошибке при `status = 'failed'` |")
    add("")

    add("## 3. CLI-инструкция запуска")
    add("")
    add("```powershell")
    add("# Загрузить следующий пакет (по умолчанию 1 row group = 100 000 строк)")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next")
    add("")
    add("# Загрузить 3 пакета подряд (по 100 000 строк каждый)")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --batch-size-rg 1 --max-batches 3")
    add("")
    add("# Загрузить пакет размером ~300 000 строк (3 row groups)")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --batch-rows 300000")
    add("")
    add("# Идемпотентный повтор уже загруженного пакета по batch_id")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode replay --batch-id 2")
    add("")
    add("# Идемпотентный повтор по диапазону row groups")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode replay --rg-from 1 --rg-to 1")
    add("")
    add("# Тест отката при сбое (ошибка после COPY перед COMMIT)")
    add(".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --simulate-error")
    add("```")
    add("")

    add("## 4. Результаты пробной загрузки и автотестов")
    add("")
    add("### 4.1. Журнал выполненных пакетов (`raw.load_batch`)")
    add("")
    add("| `batch_id` | Режим | `rg` | `row_seq` | Статус | `rows` (game / review) | Время, с | Ошибка |")
    add("|---:|---|---|---|---:|---|---:|---|")
    for b in m["batch_log"]:
        mode = "REPLAY" if b["is_replay"] else "LOAD"
        err = b["error_message"] or "—"
        add(
            f"| {b['batch_id']} | {mode} | `{b['rg_from']}..{b['rg_to']}` | `{_fmt_int(b['row_seq_from'])}..{_fmt_int(b['row_seq_to'])}` | "
            f"`{b['status']}` | {_fmt_int(b['rows_read'])} ({_fmt_int(b['rows_games'])} / {_fmt_int(b['rows_reviews'])}) | "
            f"{b['duration_sec']:.2f} | {err} |"
        )
    add("")

    add("### 4.2. Скорость и потребление памяти")
    add(f"- **Загрузка 3 первых пакетов (300 000 строк: 94 948 `game` + 205 052 `review`):** wall time **{perf['initial_3_batches_wall_sec']} с**, пиковый RSS **{perf['initial_3_batches_peak_rss_mb']} МиБ** (обусловлено тяжёлыми текстовыми полями каталога в `rg 0`).")
    add(f"- **Повтор (`replay`) пакета 2 (100 000 отзывов):** wall time **{perf['replay_batch2_wall_sec']} с**.")
    add(f"- **Восстановление (`rg 3`, 100 000 отзывов):** wall time **{perf['recovery_batch_wall_sec']} с**, пиковый RSS **{perf['recovery_batch_peak_rss_mb']} МиБ**.")
    add(f"- **Итого по 4 успешным уникальным `rg` (400 000 строк):** суммарно {perf['total_db_duration_sec_4_rg']} с, средняя скорость **{_fmt_int(perf['avg_rows_per_sec'])} строк/с** (на прогретом батче отзывов — до 16–24 тыс. строк/с).")
    add("")

    add("### 4.3. Сводка проверок целостности (`verify_l3_loader.py`)")
    add("")
    add("| Проверка | Статус |")
    add("|---|---|")
    for k, v in checks.items():
        add(f"| `{k}` | **{'PASS' if v else 'FAIL'}** |")
    add("")
    add(f"- После 3 пакетов: `raw_total={_fmt_int(c3['raw_total'])}`, `ods_games={_fmt_int(c3['ods_games'])}`, `ods_reviews={_fmt_int(c3['ods_reviews'])}`.")
    add(f"- После `replay` пакета 2: `raw_total={_fmt_int(cr['raw_total'])}`, `raw_distinct_row_seq={_fmt_int(cr['raw_distinct_row_seq'])}` (0 дублей).")
    add(f"- После имитации сбоя (`rg 3`): `raw_total={_fmt_int(cf['raw_total'])}` (полный откат, 0 частичных строк).")
    add(f"- После восстановления (`rg 3`): `raw_total={_fmt_int(crec['raw_total'])}`, `ods_games={_fmt_int(crec['ods_games'])}`, `ods_reviews={_fmt_int(crec['ods_reviews'])}`.")
    add("")

    return "\n".join(lines)


def _set_cell_shading(cell: Any, fill_hex: str) -> None:
    cell._tc.get_or_add_tcPr().append(parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>'))


def _set_cell_margins(cell: Any, top: int = 75, bottom: int = 75, left: int = 95, right: int = 95) -> None:
    tc_mar = OxmlElement("w:tcMar")
    for m_name, val in [("top", top), ("bottom", bottom), ("left", left), ("right", right)]:
        node = OxmlElement(f"w:{m_name}")
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tc_mar.append(node)
    cell._tc.get_or_add_tcPr().append(tc_mar)


def _set_repeat_header(row: Any) -> None:
    row._tr.get_or_add_trPr().append(OxmlElement("w:tblHeader"))


def _prevent_split(row: Any) -> None:
    row._tr.get_or_add_trPr().append(OxmlElement("w:cantSplit"))


def _set_borders(table: Any) -> None:
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        '<w:top w:val="single" w:sz="6" w:space="0" w:color="B8C4D4"/>'
        '<w:bottom w:val="single" w:sz="8" w:space="0" w:color="1F3864"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="DCE3EC"/>'
        '<w:left w:val="none"/><w:right w:val="none"/><w:insideV w:val="none"/>'
        "</w:tblBorders>"
    )
    table._tbl.tblPr.append(borders)


def _add_table(doc: Document, headers: list[str], rows: list[list[str]], widths_cm: list[float], right_cols: set[int] | None = None, font_pt: float = 8.2) -> None:
    right_cols = right_cols or set()
    table = doc.add_table(rows=1 + len(rows), cols=len(headers))
    table.alignment = WD_TABLE_ALIGNMENT.CENTER
    table.autofit = False
    _set_borders(table)

    hdr = table.rows[0]
    _set_repeat_header(hdr)
    _prevent_split(hdr)
    for i, text in enumerate(headers):
        cell = hdr.cells[i]
        cell.width = Cm(widths_cm[i])
        cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
        _set_cell_shading(cell, "1F3864")
        _set_cell_margins(cell, top=85, bottom=85)
        p = cell.paragraphs[0]
        p.paragraph_format.space_before = Pt(0)
        p.paragraph_format.space_after = Pt(0)
        p.alignment = WD_ALIGN_PARAGRAPH.RIGHT if i in right_cols else WD_ALIGN_PARAGRAPH.LEFT
        r = p.add_run(text)
        r.bold = True
        r.font.name = "Calibri"
        r.font.size = Pt(font_pt)
        r.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF)

    for r_idx, row_vals in enumerate(rows):
        row = table.rows[r_idx + 1]
        _prevent_split(row)
        bg = "F4F7FB" if r_idx % 2 == 1 else "FFFFFF"
        for i, val in enumerate(row_vals):
            cell = row.cells[i]
            cell.width = Cm(widths_cm[i])
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            _set_cell_shading(cell, bg)
            _set_cell_margins(cell, top=60, bottom=60)
            p = cell.paragraphs[0]
            p.paragraph_format.space_before = Pt(0)
            p.paragraph_format.space_after = Pt(0)
            p.alignment = WD_ALIGN_PARAGRAPH.RIGHT if i in right_cols else WD_ALIGN_PARAGRAPH.LEFT
            r = p.add_run(str(val))
            r.font.name = "Calibri"
            r.font.size = Pt(font_pt)
            r.font.color.rgb = RGBColor(0x1E, 0x24, 0x2B)

    sp = doc.add_paragraph()
    sp.paragraph_format.space_before = Pt(0)
    sp.paragraph_format.space_after = Pt(4)


def _add_heading(doc: Document, text: str, level: int) -> None:
    p = doc.add_heading(text, level=level)
    p.paragraph_format.space_before = Pt(11 if level == 1 else 8)
    p.paragraph_format.space_after = Pt(4)
    p.paragraph_format.keep_with_next = True
    for r in p.runs:
        r.font.name = "Calibri"
        r.font.color.rgb = RGBColor(0x1F, 0x38, 0x64) if level <= 2 else RGBColor(0x2B, 0x4C, 0x7E)


def _add_bullet(doc: Document, lead: str, body: str) -> None:
    p = doc.add_paragraph(style="List Bullet")
    p.paragraph_format.space_before = Pt(1)
    p.paragraph_format.space_after = Pt(2.5)
    p.paragraph_format.line_spacing = 1.15
    r1 = p.add_run(lead)
    r1.bold = True
    r1.font.name = "Calibri"
    r1.font.size = Pt(9.5)
    r2 = p.add_run(body)
    r2.font.name = "Calibri"
    r2.font.size = Pt(9.5)


def _add_code_block(doc: Document, code_text: str) -> None:
    tbl = doc.add_table(rows=1, cols=1)
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    cell = tbl.rows[0].cells[0]
    cell.width = Cm(18.0)
    _set_cell_shading(cell, "F2F4F8")
    _set_cell_margins(cell, top=90, bottom=90, left=130, right=130)
    p = cell.paragraphs[0]
    p.paragraph_format.space_before = Pt(0)
    p.paragraph_format.space_after = Pt(0)
    r = p.add_run(code_text)
    r.font.name = "Consolas"
    r.font.size = Pt(8.5)
    r.font.color.rgb = RGBColor(0x1A, 0x20, 0x2C)
    sp = doc.add_paragraph()
    sp.paragraph_format.space_after = Pt(4)


def build_docx(m: dict[str, Any]) -> None:
    perf = m["performance"]
    doc = Document()
    sec = doc.sections[0]
    sec.page_width = Cm(21.0)
    sec.page_height = Cm(29.7)
    sec.top_margin = Cm(1.5)
    sec.bottom_margin = Cm(1.5)
    sec.left_margin = Cm(1.5)
    sec.right_margin = Cm(1.5)

    normal = doc.styles["Normal"]
    normal.font.name = "Calibri"
    normal.font.size = Pt(9.5)

    t = doc.add_paragraph()
    t.paragraph_format.space_after = Pt(3)
    tr = t.add_run("Спецификация пакетного загрузчика RAW/ODS (Этап Л3: Steam DWH)")
    tr.bold = True
    tr.font.name = "Calibri"
    tr.font.size = Pt(15.5)
    tr.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)

    sub = doc.add_paragraph()
    sub.paragraph_format.space_after = Pt(8)
    sr = sub.add_run(
        f"Дата: {m['generated_at_utc']}  |  Скрипт: scripts/load_raw_ods.py  |  "
        f"Автотесты: {'11/11 PASS' if m['all_checks_passed'] else 'FAIL'}"
    )
    sr.font.name = "Calibri"
    sr.font.size = Pt(9)
    sr.font.color.rgb = RGBColor(0x4A, 0x55, 0x68)

    _add_heading(doc, "1. Аудит контракта с DDL Никиты", 1)
    _add_table(
        doc,
        ["Объект", "Колонок", "Результат сверки"],
        [
            ["raw.steam_unified", "75", "72/72 колонок Parquet (TEXT) + load_id, loaded_at, source_file"],
            ["ods.games", "51", "Полное совпадение. Переполнений INTEGER/NUMERIC(10,2) нет (price 0..999.98)"],
            ["ods.reviews", "27", "Полное совпадение. BIGINT для recommendationid, author_steamid, votes_funny, comment_count, row_seq"],
            ["raw.load_batch", "16", "Добавлено в sql/15_etl_batch_log.sql (ссылка была в 10_raw.sql, но таблица отсутствовала)"],
        ],
        [3.6, 1.8, 12.6],
        right_cols={1},
    )
    _add_bullet(doc, "Для Никиты (sql/15_etl_batch_log.sql): ", "файл уже запускается по алфавиту между 10_raw.sql и 20_ods.sql при инициализации PostgreSQL; существующие SQL-файлы не изменены.")
    _add_bullet(doc, "Для Никиты (индексы на RAW и ODS): ", "для частых replay на 14.9 млн строк в будущем стоит рассмотреть индекс по raw.steam_unified(row_seq/load_id); для массовой заливки (Н5) вторичные индексы ods.reviews можно пересоздавать после COPY.")
    _add_bullet(doc, "Сверка числа таблиц: ", "с учётом sql/50_market.sql и sql/15_etl_batch_log.sql в БД создано 23 базовых таблицы (raw: 2, ods: 2, dds: 10, dm: 9).")

    _add_heading(doc, "2. Архитектура загрузчика и журнал пакетов", 1)
    _add_bullet(doc, "Потоковое чтение Parquet: ", "pyarrow.parquet.ParquetFile.read_row_group() по 1 группе (100 000 строк) с release_unused(), без загрузки файла в ОЗУ.")
    _add_bullet(doc, "Быстрая запись через COPY: ", "psycopg v3 COPY FROM STDIN в текстовом протоколе; спецсимволы экранируются драйвером, NUL-байты (\\x00) очищаются и считаются в nul_bytes_replaced.")
    _add_bullet(doc, "Смешанная группа 0: ", "row_seq 1..100 000 автоматически разделяется на 94 948 'game' (ods.games) и 5 052 'review' (ods.reviews); порядок game -> review соблюдён.")
    _add_bullet(doc, "Атомарность и идемпотентность: ", "статус running создаётся до загрузки; DELETE (при replay) + COPY в RAW/ODS + status='success' коммитятся одной транзакцией; при ошибке выполняется полный ROLLBACK и запись status='failed' с текстом ошибки.")

    _add_heading(doc, "3. CLI-инструкция запуска", 1)
    _add_code_block(
        doc,
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next\n"
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --batch-size-rg 1 --max-batches 3\n"
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --batch-rows 300000\n"
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode replay --batch-id 2\n"
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode replay --rg-from 1 --rg-to 1\n"
        ".\\.venv\\Scripts\\python.exe scripts\\load_raw_ods.py --mode next --simulate-error",
    )

    _add_heading(doc, "4. Результаты пробной загрузки и автотестов", 1)
    blog_rows = [
        [
            str(b["batch_id"]),
            "REPLAY" if b["is_replay"] else "LOAD",
            f"{b['rg_from']}..{b['rg_to']}",
            f"{_fmt_int(b['row_seq_from'])}..{_fmt_int(b['row_seq_to'])}",
            b["status"],
            f"{_fmt_int(b['rows_read'])} ({_fmt_int(b['rows_games'])}/{_fmt_int(b['rows_reviews'])})",
            f"{b['duration_sec']:.2f}",
            (b["error_message"] or "—")[:48],
        ]
        for b in m["batch_log"]
    ]
    _add_table(
        doc,
        ["ID", "Режим", "rg", "row_seq", "Статус", "Строк (G/R)", "Сек", "Ошибка"],
        blog_rows,
        [1.0, 1.5, 1.2, 2.9, 1.5, 3.6, 1.3, 5.0],
        right_cols={0, 6},
        font_pt=7.8,
    )

    _add_bullet(
        doc,
        "Скорость и память: ",
        f"3 первых пакета (300 000 строк) — {perf['initial_3_batches_wall_sec']} с, пик RSS {perf['initial_3_batches_peak_rss_mb']} МиБ (rg 0 с карточками игр); replay пакета 2 — {perf['replay_batch2_wall_sec']} с; восстановление rg 3 — {perf['recovery_batch_wall_sec']} с (пик RSS {perf['recovery_batch_peak_rss_mb']} МиБ); средняя скорость по 4 уникальным rg — {_fmt_int(perf['avg_rows_per_sec'])} строк/с.",
    )

    chk_rows = [[k, "PASS" if v else "FAIL"] for k, v in m["checks"].items()]
    _add_table(doc, ["Автотест", "Статус"], chk_rows, [14.5, 3.5], font_pt=8.2)

    DOCX_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    doc.save(DOCX_OUTPUT_PATH)


def main() -> None:
    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    MD_OUTPUT_PATH.write_text(build_markdown(metrics), encoding="utf-8")
    build_docx(metrics)
    print(f"Generated:\n - {MD_OUTPUT_PATH}\n - {DOCX_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
