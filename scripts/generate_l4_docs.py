"""Generate docs/L4_airflow_spec.md and formatted docs/L4_airflow_spec.docx."""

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
METRICS_PATH = PROJECT_ROOT / "docs" / "L4_airflow_metrics.json"
MD_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L4_airflow_spec.md"
DOCX_OUTPUT_PATH = PROJECT_ROOT / "docs" / "L4_airflow_spec.docx"


def _fmt_int(val: int | float | None) -> str:
    if val is None:
        return "—"
    return f"{int(val):,}".replace(",", " ")


def build_markdown(m: dict[str, Any]) -> str:
    runs = m["runs"]
    snaps = m["db_snapshots"]
    checks = m["checks"]
    base = m["db_baseline"]
    lines: list[str] = []
    add = lines.append

    add("# Спецификация оркестрации Apache Airflow (Этап Л4: Steam DWH)")
    add("")
    add(f"- **Дата проверки:** {m['generated_at_utc']}")
    add(f"- **DAG:** `{m['dag_id']}` (`airflow/dags/steam_dwh_batch_pipeline.py`)")
    add("- **Compose-файлы:** `docker-compose.yml` + `docker-compose.airflow.yml`")
    add("- **Кастомный образ:** `baraban-airflow:2.10.5-py3.11` (`airflow/Dockerfile`)")
    add(f"- **Web UI:** `http://localhost:8080` (логин/пароль из `.env`, по умолчанию `admin` / `admin`)")
    add(f"- **Статус автотестов:** **{'8/8 ПРОЙДЕНО' if m['all_checks_passed'] else 'ЕСТЬ ОШИБКИ'}**")
    add("")

    add("## 1. Архитектура Docker-стека и инструкция запуска")
    add("")
    add("Среда Airflow оформлена отдельным overlay-файлом `docker-compose.airflow.yml` — существующий `docker-compose.yml` Никиты **не изменялся**, и обычный `docker compose up -d` по-прежнему запускает только DWH PostgreSQL (`baraban-postgres`).")
    add("")
    add("| Сервис / контейнер | Образ | Назначение | Порты / заметки |")
    add("|---|---|---|---|")
    add("| `postgres` (`baraban-postgres`) | `postgres:17-alpine` | Основная БД хранилища `steam_dwh` | `5433:5432` (внутри сети `postgres:5432`) |")
    add("| `airflow-postgres` (`baraban-airflow-db`) | `postgres:16-alpine` | Изолированная мета-БД Airflow | Без публикации наружу, том `baraban_airflow_pgdata` |")
    add("| `airflow-init` (`baraban-airflow-init`) | `baraban-airflow:2.10.5-py3.11` | Миграция мета-БД и создание админа | Одноразовый (`restart: no`) |")
    add("| `airflow-webserver` (`baraban-airflow-webserver`) | `baraban-airflow:2.10.5-py3.11` | Web UI и REST API Airflow | `8080:8080`, healthcheck `/health` |")
    add("| `airflow-scheduler` (`baraban-airflow-scheduler`) | `baraban-airflow:2.10.5-py3.11` | Планировщик (`LocalExecutor`, без Celery/Redis) | Минимальный расход ОЗУ для Windows |")
    add("")
    add("**Основные зависимости образа `airflow/Dockerfile`:** база `apache/airflow:2.10.5-python3.11` + `numpy<2.0.0`, `pyarrow==18.1.0` (совместима с `numpy 1.26.4` в образе Airflow), `psycopg[binary]>=3.2.0`, `python-dotenv>=1.0.0`.")
    add("")
    add("**Команды управления:**")
    add("```powershell")
    add("# Запуск PostgreSQL DWH + Airflow одной командой")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build")
    add("")
    add("# Проверка состояния контейнеров и ошибок импорта DAG")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags list-import-errors")
    add("")
    add("# Постановка DAG на паузу / снятие с паузы")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags pause steam_dwh_batch_pipeline")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause steam_dwh_batch_pipeline")
    add("")
    add("# Ручной запуск следующего пакета / replay")
    add('docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger steam_dwh_batch_pipeline --conf \'{"mode": "next", "batch_size_rg": 1}\'')
    add('docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger steam_dwh_batch_pipeline --conf \'{"mode": "replay", "batch_id": 12}\'')
    add("")
    add("# Остановка только Airflow (DWH остаётся работать) / всего стека")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml stop airflow-webserver airflow-scheduler airflow-postgres")
    add("docker compose -f docker-compose.yml -f docker-compose.airflow.yml down")
    add("```")
    add("")

    add("## 2. Граф задач DAG `steam_dwh_batch_pipeline`")
    add("")
    add("```text")
    add("check_dwh_and_source >> load_raw_ods >> transform_dds >> [refresh_dm_reviews, refresh_dm_market] >> verify_batch_integrity")
    add("```")
    add("")
    add("- **Расписание (`schedule`):** переменная окружения `AIRFLOW_DWH_SCHEDULE` (по умолчанию `*/15 * * * *`).")
    add("- **Защита от пересечений и неконтролируемой заливки:** `catchup=False`, `max_active_runs=1`, `is_paused_upon_creation=True`.")
    add("- **Политика повторов (`default_args`):** `retries=2`, `retry_delay=30s`, `retry_exponential_backoff=True`, `trigger_rule='all_success'` (при сбое любого шага все зависимые получают `upstream_failed`). Для детерминированных тестов `simulate_error_step` используется `AirflowFailException`, чтобы не ждать экспоненциальных ретраев.")
    add("- **Параметры `dag_run.conf`:**")
    add("  - `mode`: `'next'` (по умолчанию) или `'replay'`;")
    add("  - `batch_id`: `int` (для `replay` конкретного пакета из `raw.load_batch`);")
    add("  - `batch_size_rg`: `int` (по умолчанию `1` row group = 100 000 строк);")
    add("  - `simulate_error_step`: `null` | `'load_raw_ods'` | `'transform_dds'` | `'refresh_dm'`;")
    add("  - `snapshot_date`, `market_expected_games`: необязательное переопределение параметров `dm.refresh_market()`.")
    add("")

    add("## 3. Контракт интеграции для Никиты и Кирилла (и аудит `sql/50_market.sql`)")
    add("")
    add("Существующие файлы Никиты и Кирилла **не изменялись**. Для бесшовного подключения Н3/Н4/К4 созданы папки с README-контрактами:")
    add("")
    add("| Задача Airflow | Папка SQL | Поведение, пока `*.sql` нет | Контракт после добавления SQL |")
    add("|---|---|---|---|")
    add("| `transform_dds` | `sql/transforms/dds/` | Лог `[PENDING N3]`, проверка доступности `ods`/`dds`, передача `batch_id` дальше | Выполнение всех `*.sql` по алфавиту в одной транзакции под `steam_loader` с параметрами `:batch_id` / `%(batch_id)s`, `%(row_seq_from)s`, `%(row_seq_to)s`, `%(rg_from)s`, `%(rg_to)s` |")
    add("| `refresh_dm_reviews` | `sql/transforms/dm_reviews/` | Лог `[PENDING N4]`, проверка `dm.fact_review_daily` | Аналогичный идемпотентный SQL-раннер по алфавиту |")
    add("| `refresh_dm_market` | `sql/transforms/dm_market/` | Проверка `dm.refresh_market()` и `count(*) FROM dds.game WHERE is_catalog` | При `0` или частичном заполнении DDS — безопасное ожидание `[PENDING N3/MARKET]`; при `== MARKET_EXPECTED_GAMES` (`94948`) — автоматический вызов `dm.refresh_market(MARKET_SNAPSHOT_DATE, MARKET_EXPECTED_GAMES)` |")
    add("")
    add("**Аудит `sql/50_market.sql` Кирилла:**")
    add("- **DDL-часть (`CREATE TABLE IF NOT EXISTS dm.bridge_market_developer`, `CREATE OR REPLACE FUNCTION dm.refresh_market / dm.market_games`):** полностью идемпотентна и уже применена в `baraban-postgres`.")
    add("- **DML-вызов `dm.refresh_market(p_snapshot_date, p_expected_games)`:** идемпотентен при повторных вызовах на одном снимке, **но содержит строгую проверку** `IF v_count <> p_expected_games THEN RAISE EXCEPTION` (`dds.game WHERE is_catalog`), поэтому на пустом или частично загруженном DDS (до появления Н3) вызывать его напрямую нельзя — `refresh_dm_market` автоматически дождётся полной загрузки каталога в `dds.game`.")
    add("")

    add("## 4. Протокол сквозных проверок (`scripts/verify_l4_airflow.py`)")
    add("")
    add(f"- **Импорт DAG (`airflow dags list-import-errors`):** `0` ошибок, DAG `{m['dag_id']}` виден.")
    add(f"- **Web UI Health (`http://localhost:8080/health`):** HTTP `{m['health']['http_status']}` (`metadatabase`: `{m['health']['body']['metadatabase']['status']}`, `scheduler`: `{m['health']['body']['scheduler']['status']}`).")
    add(f"- **Состояние БД до тестов (Scenario 1 baseline):** `raw_total={_fmt_int(base['raw_total'])}`, `ods_games={_fmt_int(base['ods_games'])}`, `ods_reviews={_fmt_int(base['ods_reviews'])}`.")
    add("")
    add("| Сценарий | `run_id` | Статус DAG | Время, с | Состояние ключевых задач |")
    add("|---|---|---|---:|---|")
    for label, key in [
        ("1. Пакет #1 (`next`)", "seq1"),
        ("1. Пакет #2 (`next`)", "seq2"),
        ("2. Повтор (`replay`)", "replay"),
        ("3a. Сбой `load_raw_ods`", "fail_load_raw_ods"),
        ("3b. Восстановление (`next`)", "recover"),
        ("3c. Сбой `transform_dds`", "fail_transform_dds"),
    ]:
        r = runs[key]
        ts = r["task_states"]
        summary_ts = ", ".join(f"{k}={v}" for k, v in sorted(ts.items()))
        add(f"| {label} | `{r['run_id']}` | **`{r['state']}`** | {r['elapsed_sec']:.1f} | `{summary_ts}` |")
    add("")

    add("**Журнал новых записей `raw.load_batch` за время прогона:**")
    add("")
    add("| `batch_id` | Режим | `rg` | `row_seq` | Статус | Строк | Сек |")
    add("|---:|---|---|---|---:|---:|---:|")
    for b in m["new_batch_log_rows"]:
        mode = "REPLAY" if b["is_replay"] else "LOAD"
        add(
            f"| {b['batch_id']} | {mode} | `{b['rg_from']}..{b['rg_to']}` | "
            f"`{_fmt_int(b['row_seq_from'])}..{_fmt_int(b['row_seq_to'])}` | `{b['status']}` | "
            f"{_fmt_int(b['rows_read'])} | {b['duration_sec']:.2f} |"
        )
    add("")

    add("**Итоговые проверки (`verify_l4_airflow.py`):**")
    add("")
    add("| Проверка | Статус |")
    add("|---|---|")
    for k, v in checks.items():
        add(f"| `{k}` | **{'PASS' if v else 'FAIL'}** |")
    add("")
    add(f"- После 2 последовательных запусков: `raw_total={_fmt_int(snaps['after_seq']['raw_total'])}` (`+200 000`), `0` дублей по `row_seq`.")
    add(f"- После `replay`: `raw_total={_fmt_int(snaps['after_replay']['raw_total'])}` (без изменений), `0` дублей.")
    add(f"- После сбоя `load_raw_ods`: `raw_total={_fmt_int(snaps['after_fail_load']['raw_total'])}` (полный откат), все зависимые задачи — `upstream_failed`.")
    add(f"- После восстановления: `raw_total={_fmt_int(snaps['after_recover']['raw_total'])}` (`+100 000`), подхвачена ровно та же row group, `0` дублей.")
    add("- По окончании проверок DAG возвращён на паузу (`airflow dags pause steam_dwh_batch_pipeline`).")
    add("")

    return "\n".join(lines)


def _set_cell_shading(cell: Any, fill_hex: str) -> None:
    cell._tc.get_or_add_tcPr().append(parse_xml(f'<w:shd {nsdecls("w")} w:fill="{fill_hex}"/>'))


def _set_cell_margins(cell: Any, top: int = 75, bottom: int = 75, left: int = 90, right: int = 90) -> None:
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


def _add_table(doc: Document, headers: list[str], rows: list[list[str]], widths_cm: list[float], right_cols: set[int] | None = None, font_pt: float = 8.0) -> None:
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
        _set_cell_margins(cell, top=80, bottom=80)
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
            _set_cell_margins(cell, top=55, bottom=55)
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
    _set_cell_margins(cell, top=85, bottom=85, left=120, right=120)
    p = cell.paragraphs[0]
    p.paragraph_format.space_before = Pt(0)
    p.paragraph_format.space_after = Pt(0)
    r = p.add_run(code_text)
    r.font.name = "Consolas"
    r.font.size = Pt(8.0)
    r.font.color.rgb = RGBColor(0x1A, 0x20, 0x2C)
    sp = doc.add_paragraph()
    sp.paragraph_format.space_after = Pt(4)


def build_docx(m: dict[str, Any]) -> None:
    runs = m["runs"]
    doc = Document()
    sec = doc.sections[0]
    sec.page_width = Cm(21.0)
    sec.page_height = Cm(29.7)
    sec.top_margin = Cm(1.5)
    sec.bottom_margin = Cm(1.5)
    sec.left_margin = Cm(1.5)
    sec.right_margin = Cm(1.5)

    doc.styles["Normal"].font.name = "Calibri"
    doc.styles["Normal"].font.size = Pt(9.5)

    t = doc.add_paragraph()
    t.paragraph_format.space_after = Pt(3)
    tr = t.add_run("Спецификация оркестрации Apache Airflow (Этап Л4: Steam DWH)")
    tr.bold = True
    tr.font.name = "Calibri"
    tr.font.size = Pt(15.5)
    tr.font.color.rgb = RGBColor(0x1F, 0x38, 0x64)

    sub = doc.add_paragraph()
    sub.paragraph_format.space_after = Pt(8)
    sr = sub.add_run(
        f"Дата: {m['generated_at_utc']}  |  DAG: {m['dag_id']}  |  "
        f"Web UI: http://localhost:8080 (admin/admin)  |  "
        f"Автотесты: {'8/8 PASS' if m['all_checks_passed'] else 'FAIL'}"
    )
    sr.font.name = "Calibri"
    sr.font.size = Pt(8.8)
    sr.font.color.rgb = RGBColor(0x4A, 0x55, 0x68)

    _add_heading(doc, "1. Архитектура Docker-стека", 1)
    _add_table(
        doc,
        ["Сервис / контейнер", "Образ", "Назначение", "Порты / примечание"],
        [
            ["postgres (baraban-postgres)", "postgres:17-alpine", "DWH БД steam_dwh", "5433:5432 (внутри postgres:5432)"],
            ["airflow-postgres", "postgres:16-alpine", "Мета-БД Airflow", "Внутренняя сеть, baraban_airflow_pgdata"],
            ["airflow-init", "baraban-airflow:2.10.5-py3.11", "Миграция БД и админ", "Одноразовый (restart: no)"],
            ["airflow-webserver", "baraban-airflow:2.10.5-py3.11", "Web UI и REST API", "8080:8080, /health"],
            ["airflow-scheduler", "baraban-airflow:2.10.5-py3.11", "LocalExecutor", "Без Celery/Redis"],
        ],
        [4.5, 4.4, 3.8, 5.3],
    )
    _add_code_block(
        doc,
        "docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build\n"
        "docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags list-import-errors\n"
        "docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags pause steam_dwh_batch_pipeline",
    )

    _add_heading(doc, "2. Граф DAG и параметры запуска", 1)
    _add_code_block(
        doc,
        "check_dwh_and_source >> load_raw_ods >> transform_dds >> [refresh_dm_reviews, refresh_dm_market] >> verify_batch_integrity",
    )
    _add_bullet(doc, "Политики запуска: ", "schedule = AIRFLOW_DWH_SCHEDULE (*/15 * * * *), catchup=False, max_active_runs=1, is_paused_upon_creation=True.")
    _add_bullet(doc, "Обработка ошибок: ", "retries=2, retry_delay=30s, retry_exponential_backoff=True, trigger_rule='all_success' (все зависимые при сбое получают upstream_failed).")
    _add_bullet(doc, "Параметры dag_run.conf: ", "mode ('next'/'replay'), batch_id, batch_size_rg (по умолчанию 1 = 100k строк), simulate_error_step ('load_raw_ods'/'transform_dds'/'refresh_dm').")

    _add_heading(doc, "3. Контракт для Никиты и Кирилла (и аудит sql/50_market.sql)", 1)
    _add_table(
        doc,
        ["Задача Airflow", "Папка SQL", "Поведение до добавления SQL", "После добавления *.sql"],
        [
            ["transform_dds", "sql/transforms/dds/", "[PENDING N3], проверка ods/dds", "Запуск по алфавиту в транзакции (:batch_id)"],
            ["refresh_dm_reviews", "sql/transforms/dm_reviews/", "[PENDING N4], проверка dm.fact_review_daily", "Запуск по алфавиту в транзакции (:batch_id)"],
            ["refresh_dm_market", "sql/transforms/dm_market/", "Проверка dm.refresh_market() и dds.game", "Автовызов при count(is_catalog) == 94 948"],
        ],
        [3.3, 4.0, 4.8, 5.9],
        font_pt=7.8,
    )
    _add_bullet(doc, "Аудит sql/50_market.sql: ", "DDL идемпотентен и уже накатан. Вызов dm.refresh_market() требует строго полного каталога в dds.game (is_catalog=true), иначе выбрасывает исключение — поэтому задача refresh_dm_market безопасно ждёт наполнения DDS.")

    _add_heading(doc, "4. Результаты сквозных проверок", 1)
    run_rows = [
        [label, runs[key]["run_id"], runs[key]["state"], f"{runs[key]['elapsed_sec']:.1f}"]
        for label, key in [
            ("1. Последовательный #1", "seq1"),
            ("1. Последовательный #2", "seq2"),
            ("2. Повтор (replay)", "replay"),
            ("3a. Сбой load_raw_ods", "fail_load_raw_ods"),
            ("3b. Восстановление", "recover"),
            ("3c. Сбой transform_dds", "fail_transform_dds"),
        ]
    ]
    _add_table(doc, ["Сценарий", "run_id", "Статус", "Время, с"], run_rows, [4.6, 7.6, 3.0, 2.8], right_cols={3})

    blog_rows = [
        [
            str(b["batch_id"]),
            "REPLAY" if b["is_replay"] else "LOAD",
            f"{b['rg_from']}..{b['rg_to']}",
            f"{_fmt_int(b['row_seq_from'])}..{_fmt_int(b['row_seq_to'])}",
            b["status"],
            _fmt_int(b["rows_read"]),
            f"{b['duration_sec']:.2f}",
        ]
        for b in m["new_batch_log_rows"]
    ]
    _add_table(doc, ["ID", "Режим", "rg", "row_seq", "Статус", "Строк", "Сек"], blog_rows, [1.4, 2.1, 1.8, 4.7, 2.3, 3.2, 2.5], right_cols={0, 5, 6})

    chk_rows = [[k, "PASS" if v else "FAIL"] for k, v in m["checks"].items()]
    _add_table(doc, ["Проверка", "Статус"], chk_rows, [14.5, 3.5])

    DOCX_OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    doc.save(DOCX_OUTPUT_PATH)


def main() -> None:
    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    MD_OUTPUT_PATH.write_text(build_markdown(metrics), encoding="utf-8")
    build_docx(metrics)
    print(f"Generated:\n - {MD_OUTPUT_PATH}\n - {DOCX_OUTPUT_PATH}")


if __name__ == "__main__":
    main()
