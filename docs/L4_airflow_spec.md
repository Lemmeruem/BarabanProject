# Спецификация оркестрации Apache Airflow (Этап Л4: Steam DWH)

- **Дата проверки:** 2026-12-18 22:24:13 UTC
- **DAG:** `steam_dwh_batch_pipeline` (`airflow/dags/steam_dwh_batch_pipeline.py`)
- **Compose-файлы:** `docker-compose.yml` + `docker-compose.airflow.yml`
- **Кастомный образ:** `baraban-airflow:2.10.5-py3.11` (`airflow/Dockerfile`)
- **Web UI:** `http://localhost:8080` (логин/пароль из `.env`, по умолчанию `admin` / `admin`)
- **Статус автотестов:** **8/8 ПРОЙДЕНО**

## 1. Архитектура Docker-стека и инструкция запуска

Среда Airflow оформлена отдельным overlay-файлом `docker-compose.airflow.yml` — существующий `docker-compose.yml` Никиты **не изменялся**, и обычный `docker compose up -d` по-прежнему запускает только DWH PostgreSQL (`baraban-postgres`).

| Сервис / контейнер | Образ | Назначение | Порты / заметки |
|---|---|---|---|
| `postgres` (`baraban-postgres`) | `postgres:17-alpine` | Основная БД хранилища `steam_dwh` | `5433:5432` (внутри сети `postgres:5432`) |
| `airflow-postgres` (`baraban-airflow-db`) | `postgres:16-alpine` | Изолированная мета-БД Airflow | Без публикации наружу, том `baraban_airflow_pgdata` |
| `airflow-init` (`baraban-airflow-init`) | `baraban-airflow:2.10.5-py3.11` | Миграция мета-БД и создание админа | Одноразовый (`restart: no`) |
| `airflow-webserver` (`baraban-airflow-webserver`) | `baraban-airflow:2.10.5-py3.11` | Web UI и REST API Airflow | `8080:8080`, healthcheck `/health` |
| `airflow-scheduler` (`baraban-airflow-scheduler`) | `baraban-airflow:2.10.5-py3.11` | Планировщик (`LocalExecutor`, без Celery/Redis) | Минимальный расход ОЗУ для Windows |

**Основные зависимости образа `airflow/Dockerfile`:** база `apache/airflow:2.10.5-python3.11` + `numpy<2.0.0`, `pyarrow==18.1.0` (совместима с `numpy 1.26.4` в образе Airflow), `psycopg[binary]>=3.2.0`, `python-dotenv>=1.0.0`.

**Команды управления:**
```powershell
# Запуск PostgreSQL DWH + Airflow одной командой
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build

# Проверка состояния контейнеров и ошибок импорта DAG
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags list-import-errors

# Постановка DAG на паузу / снятие с паузы
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags pause steam_dwh_batch_pipeline
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause steam_dwh_batch_pipeline

# Ручной запуск следующего пакета / replay
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger steam_dwh_batch_pipeline --conf '{"mode": "next", "batch_size_rg": 1}'
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger steam_dwh_batch_pipeline --conf '{"mode": "replay", "batch_id": 12}'

# Остановка только Airflow (DWH остаётся работать) / всего стека
docker compose -f docker-compose.yml -f docker-compose.airflow.yml stop airflow-webserver airflow-scheduler airflow-postgres
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

## 2. Граф задач DAG `steam_dwh_batch_pipeline`

```text
check_dwh_and_source >> load_raw_ods >> transform_dds >> [refresh_dm_reviews, refresh_dm_market] >> verify_batch_integrity
```

- **Расписание (`schedule`):** переменная окружения `AIRFLOW_DWH_SCHEDULE` (по умолчанию `*/15 * * * *`).
- **Защита от пересечений и неконтролируемой заливки:** `catchup=False`, `max_active_runs=1`, `is_paused_upon_creation=True`.
- **Политика повторов (`default_args`):** `retries=2`, `retry_delay=30s`, `retry_exponential_backoff=True`, `trigger_rule='all_success'` (при сбое любого шага все зависимые получают `upstream_failed`). Для детерминированных тестов `simulate_error_step` используется `AirflowFailException`, чтобы не ждать экспоненциальных ретраев.
- **Параметры `dag_run.conf`:**
  - `mode`: `'next'` (по умолчанию) или `'replay'`;
  - `batch_id`: `int` (для `replay` конкретного пакета из `raw.load_batch`);
  - `batch_size_rg`: `int` (по умолчанию `1` row group = 100 000 строк);
  - `simulate_error_step`: `null` | `'load_raw_ods'` | `'transform_dds'` | `'refresh_dm'`;
  - `snapshot_date`, `market_expected_games`: необязательное переопределение параметров `dm.refresh_market()`.

## 3. Контракт интеграции для Никиты и Кирилла (и аудит `sql/50_market.sql`)

Существующие файлы Никиты и Кирилла **не изменялись**. Для бесшовного подключения Н3/Н4/К4 созданы папки с README-контрактами:

| Задача Airflow | Папка SQL | Поведение, пока `*.sql` нет | Контракт после добавления SQL |
|---|---|---|---|
| `transform_dds` | `sql/transforms/dds/` | Лог `[PENDING N3]`, проверка доступности `ods`/`dds`, передача `batch_id` дальше | Выполнение всех `*.sql` по алфавиту в одной транзакции под `steam_loader` с параметрами `:batch_id` / `%(batch_id)s`, `%(row_seq_from)s`, `%(row_seq_to)s`, `%(rg_from)s`, `%(rg_to)s` |
| `refresh_dm_reviews` | `sql/transforms/dm_reviews/` | Лог `[PENDING N4]`, проверка `dm.fact_review_daily` | Аналогичный идемпотентный SQL-раннер по алфавиту |
| `refresh_dm_market` | `sql/transforms/dm_market/` | Проверка `dm.refresh_market()` и `count(*) FROM dds.game WHERE is_catalog` | При `0` или частичном заполнении DDS — безопасное ожидание `[PENDING N3/MARKET]`; при `== MARKET_EXPECTED_GAMES` (`94948`) — автоматический вызов `dm.refresh_market(MARKET_SNAPSHOT_DATE, MARKET_EXPECTED_GAMES)` |

**Аудит `sql/50_market.sql` Кирилла:**
- **DDL-часть (`CREATE TABLE IF NOT EXISTS dm.bridge_market_developer`, `CREATE OR REPLACE FUNCTION dm.refresh_market / dm.market_games`):** полностью идемпотентна и уже применена в `baraban-postgres`.
- **DML-вызов `dm.refresh_market(p_snapshot_date, p_expected_games)`:** идемпотентен при повторных вызовах на одном снимке, **но содержит строгую проверку** `IF v_count <> p_expected_games THEN RAISE EXCEPTION` (`dds.game WHERE is_catalog`), поэтому на пустом или частично загруженном DDS (до появления Н3) вызывать его напрямую нельзя — `refresh_dm_market` автоматически дождётся полной загрузки каталога в `dds.game`.

## 4. Протокол сквозных проверок (`scripts/verify_l4_airflow.py`)

- **Импорт DAG (`airflow dags list-import-errors`):** `0` ошибок, DAG `steam_dwh_batch_pipeline` виден.
- **Web UI Health (`http://localhost:8080/health`):** HTTP `200` (`metadatabase`: `healthy`, `scheduler`: `healthy`).
- **Состояние БД до тестов (Scenario 1 baseline):** `raw_total=800 000`, `ods_games=94 948`, `ods_reviews=705 052`.

| Сценарий | `run_id` | Статус DAG | Время, с | Состояние ключевых задач |
|---|---|---|---:|---|
| 1. Пакет #1 (`next`) | `l4_seq1_20261218_222152` | **`success`** | 14.6 | `check_dwh_and_source=success, load_raw_ods=success, refresh_dm_market=success, refresh_dm_reviews=success, transform_dds=success, verify_batch_integrity=success` |
| 1. Пакет #2 (`next`) | `l4_seq2_20261218_222152` | **`success`** | 15.1 | `check_dwh_and_source=success, load_raw_ods=success, refresh_dm_market=success, refresh_dm_reviews=success, transform_dds=success, verify_batch_integrity=success` |
| 2. Повтор (`replay`) | `l4_replay_20261218_222152` | **`success`** | 14.7 | `check_dwh_and_source=success, load_raw_ods=success, refresh_dm_market=success, refresh_dm_reviews=success, transform_dds=success, verify_batch_integrity=success` |
| 3a. Сбой `load_raw_ods` | `l4_fail_load_20261218_222152` | **`failed`** | 14.8 | `check_dwh_and_source=success, load_raw_ods=failed, refresh_dm_market=upstream_failed, refresh_dm_reviews=upstream_failed, transform_dds=upstream_failed, verify_batch_integrity=upstream_failed` |
| 3b. Восстановление (`next`) | `l4_recover_20261218_222152` | **`success`** | 14.7 | `check_dwh_and_source=success, load_raw_ods=success, refresh_dm_market=success, refresh_dm_reviews=success, transform_dds=success, verify_batch_integrity=success` |
| 3c. Сбой `transform_dds` | `l4_fail_dds_20261218_222152` | **`failed`** | 15.3 | `check_dwh_and_source=success, load_raw_ods=success, refresh_dm_market=upstream_failed, refresh_dm_reviews=upstream_failed, transform_dds=failed, verify_batch_integrity=upstream_failed` |

**Журнал новых записей `raw.load_batch` за время прогона:**

| `batch_id` | Режим | `rg` | `row_seq` | Статус | Строк | Сек |
|---:|---|---|---|---:|---:|---:|
| 14 | LOAD | `8..8` | `800 001..900 000` | `success` | 100 000 | 5.95 |
| 15 | LOAD | `9..9` | `900 001..1 000 000` | `success` | 100 000 | 6.45 |
| 16 | REPLAY | `9..9` | `900 001..1 000 000` | `success` | 100 000 | 6.78 |
| 17 | LOAD | `10..10` | `1 000 001..1 100 000` | `failed` | 100 000 | 6.38 |
| 18 | LOAD | `10..10` | `1 000 001..1 100 000` | `success` | 100 000 | 6.19 |
| 19 | REPLAY | `10..10` | `1 000 001..1 100 000` | `success` | 100 000 | 6.79 |

**Итоговые проверки (`verify_l4_airflow.py`):**

| Проверка | Статус |
|---|---|
| `dag_zero_import_errors` | **PASS** |
| `dag_visible` | **PASS** |
| `webui_healthy` | **PASS** |
| `scenario1_two_sequential_runs_success` | **PASS** |
| `scenario2_replay_idempotent_zero_dups` | **PASS** |
| `scenario3a_load_failure_blocks_downstream_and_rolls_back` | **PASS** |
| `scenario3b_recovery_resumes_exact_same_rg` | **PASS** |
| `scenario3c_dds_failure_blocks_dm_and_verify` | **PASS** |

- После 2 последовательных запусков: `raw_total=1 000 000` (`+200 000`), `0` дублей по `row_seq`.
- После `replay`: `raw_total=1 000 000` (без изменений), `0` дублей.
- После сбоя `load_raw_ods`: `raw_total=1 000 000` (полный откат), все зависимые задачи — `upstream_failed`.
- После восстановления: `raw_total=1 100 000` (`+100 000`), подхвачена ровно та же row group, `0` дублей.
- По окончании проверок DAG возвращён на паузу (`airflow dags pause steam_dwh_batch_pipeline`).
