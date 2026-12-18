# Спецификация пакетного загрузчика RAW/ODS (Этап Л3: Steam DWH)

- **Дата проверки:** 2026-12-18 21:59:31 UTC
- **Скрипт загрузчика:** `scripts/load_raw_ods.py`
- **Скрипт автотестов:** `scripts/verify_l3_loader.py`
- **Дополнительный DDL:** `sql/15_etl_batch_log.sql` (`raw.load_batch`)
- **Статус автотестов:** **11/11 ПРОЙДЕНО**

## 1. Аудит контракта с DDL Никиты и моделями команды

Перед запуском загрузчика выполнена автоматическая сверка `data/processed/steam_unified.parquet` (72 колонки) с файлами `sql/00_init.sql`, `sql/10_raw.sql`, `sql/20_ods.sql`, `docker-compose.yml` и `docs/N1_ddl_spec.md`:

| Объект | Колонок | Результат сверки |
|---|---:|---|
| `raw.steam_unified` | 75 | **Полное совпадение:** 72/72 колонок Parquet (все `TEXT`, `row_seq BIGINT`, `record_type TEXT`) + 3 технических поля (`load_id`, `loaded_at`, `source_file`) |
| `ods.games` | 51 | **Полное совпадение:** `row_seq`, `appid` (PK), 46 колонок каталога, `event_ts`, `load_id`, `loaded_at`. Переполнений `INTEGER` и `NUMERIC(10,2)` нет (`price` 0.00..999.98) |
| `ods.reviews` | 27 | **Полное совпадение:** `row_seq` (PK), `recommendationid`, `appid`, 20 полей отзыва, `event_ts`, `load_id`, `loaded_at`. `BIGINT` сохранён для `recommendationid`, `author_steamid`, `votes_funny`, `comment_count`, `row_seq` |
| `raw.load_batch` | 16 | **Добавлено в `sql/15_etl_batch_log.sql`:** в `sql/10_raw.sql` была ссылка на `raw.load_batch` в комментарии к `load_id`, но самой таблицы в DDL не было |

**Замечания и рекомендации для Никиты (без изменения существующих SQL-файлов):**
1. Включите `sql/15_etl_batch_log.sql` в общий набор init-скриптов (он уже подхватывается в `docker-compose.yml` по алфавиту между `10_raw.sql` и `20_ods.sql`).
2. В `sql/10_raw.sql` намеренно нет индексов на `raw.steam_unified` ради скорости `COPY`. На пробном объёме (300–400 тыс. строк) это не мешает, но для массового `replay` на полном объёме 14.9 млн строк рекомендуется на этапе Н5 рассмотреть индекс по `(row_seq)` или `(load_id)` (либо партиционирование).
3. В `N1_ddl_spec.md` указан 21 объект (в БД с учётом `sql/50_market.sql` Кирилла и `sql/15_etl_batch_log.sql` создано **23 базовых таблицы**: `raw`: 2, `ods`: 2, `dds`: 10, `dm`: 9).
4. При загрузке `ods.reviews` заметно влияние индексов `ix_ods_reviews_*` и сброса WAL на Docker Desktop Windows — при полном прогоне 14.9 млн строк (Н5) может быть выгодно снимать вторичные индексы перед массовым `COPY` и пересоздавать после.
5. Роль `steam_loader` работает корректно по принципу минимальных привилегий (`SELECT/INSERT/UPDATE/DELETE` на `raw.load_batch`, `raw.steam_unified`, `ods.games`, `ods.reviews`, `USAGE/SELECT` на sequence). Сброс `TRUNCATE ... RESTART IDENTITY` в автотестах выполняется владельцем `steam`.

## 2. Архитектура загрузчика и журнал пакетов

### 2.1. Ключевые инженерные решения
- **Потоковое чтение Parquet:** `pyarrow.parquet.ParquetFile.read_row_group()` по одной группе (100 000 строк) с последующим `release_unused()`, без загрузки всего 2.684 ГиБ файла в ОЗУ.
- **Быстрая запись через PostgreSQL COPY:** `psycopg` v3 (`cursor.copy("COPY ... FROM STDIN")` в текстовом протоколе), без построчных `INSERT`.
- **Обработка смешанной группы 0:** первая row group (`row_seq` 1..100 000) содержит `94 948` записей `'game'` и `5 052` записей `'review'`. Загрузчик фильтрует через PyArrow (`pc.equal(record_type, ...)`) и маршрутизирует `'game'` -> `ods.games` строго до `'review'` -> `ods.reviews`, при этом все строки зеркально пишутся в `raw.steam_unified`.
- **Очистка спецсимволов:** `psycopg` v3 безопасно экранирует переводы строк, табы, кавычки и Unicode; NUL-байты (`\x00`), запрещённые в PostgreSQL `TEXT`, удаляются функцией `_sanitize_str()` с подсчётом в `raw.load_batch.nul_bytes_replaced`.
- **Атомарность и журнал пакетов:**
  1. В отдельной короткой транзакции создаётся запись `raw.load_batch` со статусом `running` (`RETURNING batch_id`).
  2. В основной транзакции выполняются (при `replay` — предварительный `DELETE ... WHERE row_seq BETWEEN ...`), `COPY` в `raw.steam_unified`, `ods.games`, `ods.reviews`, затем обновление `status='success'`, `finished_at=clock_timestamp()` и `COMMIT`.
  3. При любом сбое основная транзакция откатывается (`ROLLBACK`, 0 частично записанных строк), а отдельным `COMMIT` фиксируется `status='failed'` и текст `error_message`.
  4. Режим `--mode next` ищет `MAX(rg_to)` среди `status = 'success'`, поэтому после сбоя следующий запуск автоматически повторяет упавший пакет.

### 2.2. Схема журнала пакетов (`raw.load_batch`)

| Колонка | Тип | Описание |
|---|---|---|
| `batch_id` | `BIGSERIAL PRIMARY KEY` | ID пакета (пишется в `load_id` всех целевых таблиц) |
| `source_file` | `TEXT NOT NULL` | Относительный путь к Parquet-файлу |
| `rg_from`, `rg_to` | `INTEGER NOT NULL` | Диапазон row groups (включительно, 0-based) |
| `row_seq_from`, `row_seq_to` | `BIGINT NOT NULL` | Диапазон сквозных номеров `row_seq` |
| `status` | `VARCHAR(16) NOT NULL` | `running` / `success` / `failed` (с `CHECK`) |
| `is_replay` | `BOOLEAN NOT NULL` | `true`, если пакет запущен в режиме повтора |
| `started_at`, `finished_at` | `TIMESTAMPTZ` | Время старта и завершения (`clock_timestamp()`) |
| `duration_sec` | `DOUBLE PRECISION` | Длительность обработки пакета в секундах |
| `rows_read`, `rows_games`, `rows_reviews` | `BIGINT` | Счётчики прочитанных и распределённых строк |
| `nul_bytes_replaced` | `BIGINT` | Число заменённых `\x00` при сериализации |
| `error_message` | `TEXT` | Сообщение об ошибке при `status = 'failed'` |

## 3. CLI-инструкция запуска

```powershell
# Загрузить следующий пакет (по умолчанию 1 row group = 100 000 строк)
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode next

# Загрузить 3 пакета подряд (по 100 000 строк каждый)
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode next --batch-size-rg 1 --max-batches 3

# Загрузить пакет размером ~300 000 строк (3 row groups)
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode next --batch-rows 300000

# Идемпотентный повтор уже загруженного пакета по batch_id
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode replay --batch-id 2

# Идемпотентный повтор по диапазону row groups
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode replay --rg-from 1 --rg-to 1

# Тест отката при сбое (ошибка после COPY перед COMMIT)
.\.venv\Scripts\python.exe scripts\load_raw_ods.py --mode next --simulate-error
```

## 4. Результаты пробной загрузки и автотестов

### 4.1. Журнал выполненных пакетов (`raw.load_batch`)

| `batch_id` | Режим | `rg` | `row_seq` | Статус | `rows` (game / review) | Время, с | Ошибка |
|---:|---|---|---|---:|---|---:|---|
| 1 | LOAD | `0..0` | `1..100 000` | `success` | 100 000 (94 948 / 5 052) | 56.66 | — |
| 2 | LOAD | `1..1` | `100 001..200 000` | `success` | 100 000 (0 / 100 000) | 14.96 | — |
| 3 | LOAD | `2..2` | `200 001..300 000` | `success` | 100 000 (0 / 100 000) | 19.22 | — |
| 4 | REPLAY | `1..1` | `100 001..200 000` | `success` | 100 000 (0 / 100 000) | 10.83 | — |
| 5 | LOAD | `3..3` | `300 001..400 000` | `failed` | 100 000 (0 / 100 000) | 21.10 | RuntimeError: Simulated failure before commit (--simulate-error) |
| 6 | LOAD | `3..3` | `300 001..400 000` | `success` | 100 000 (0 / 100 000) | 14.99 | — |

### 4.2. Скорость и потребление памяти
- **Загрузка 3 первых пакетов (300 000 строк: 94 948 `game` + 205 052 `review`):** wall time **93.991 с**, пиковый RSS **2168.42 МиБ** (обусловлено тяжёлыми текстовыми полями каталога в `rg 0`).
- **Повтор (`replay`) пакета 2 (100 000 отзывов):** wall time **11.633 с**.
- **Восстановление (`rg 3`, 100 000 отзывов):** wall time **15.722 с**, пиковый RSS **421.22 МиБ**.
- **Итого по 4 успешным уникальным `rg` (400 000 строк):** суммарно 105.828 с, средняя скорость **3 779 строк/с** (на прогретом батче отзывов — до 16–24 тыс. строк/с).

### 4.3. Сводка проверок целостности (`verify_l3_loader.py`)

| Проверка | Статус |
|---|---|
| `batch_log_table_exists` | **PASS** |
| `raw_table_has_75_cols` | **PASS** |
| `ods_games_has_51_cols` | **PASS** |
| `ods_reviews_has_27_cols` | **PASS** |
| `initial_3_batches_exact_300k` | **PASS** |
| `initial_ods_matches_raw` | **PASS** |
| `replay_no_duplicates_and_same_counts` | **PASS** |
| `failure_rolled_back_atomically` | **PASS** |
| `recovery_resumed_rg3_and_reached_400k` | **PASS** |
| `ods_game_review_seq_ranges_valid` | **PASS** |
| `nul_byte_sanitizer_unit_ok` | **PASS** |

- После 3 пакетов: `raw_total=300 000`, `ods_games=94 948`, `ods_reviews=205 052`.
- После `replay` пакета 2: `raw_total=300 000`, `raw_distinct_row_seq=300 000` (0 дублей).
- После имитации сбоя (`rg 3`): `raw_total=300 000` (полный откат, 0 частичных строк).
- После восстановления (`rg 3`): `raw_total=400 000`, `ods_games=94 948`, `ods_reviews=305 052`.
