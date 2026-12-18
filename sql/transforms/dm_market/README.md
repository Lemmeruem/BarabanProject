# SQL-обновление витрины рынка DM (контракт для Кирилла / K4)

Витрина рынка реализована в `sql/50_market.sql`:
- DDL (`dm.bridge_market_developer`, функции `dm.refresh_market(date, bigint)` и `dm.market_games(...)`) идемпотентен и уже накатан при инициализации PostgreSQL.
- Функция `dm.refresh_market(p_snapshot_date, p_expected_games)` **требует полностью загруженного каталога в `dds.game`** (`WHERE is_catalog = true`, строго `p_expected_games` строк — иначе выбрасывает исключение).

Поведение задачи Airflow `refresh_dm_market`:
1. Если в этой папке есть `*.sql` файлы — выполняет их в алфавитном порядке в транзакции.
2. Иначе проверяет наличие `dm.refresh_market` и число строк `SELECT count(*) FROM dds.game WHERE is_catalog`:
   - `0` (Н3 ещё не запускался) — режим ожидания `[PENDING N3/MARKET]` без падения DAG;
   - `== MARKET_EXPECTED_GAMES` (по умолчанию `94948`, настраивается в `.env` / `dag_run.conf`) — автоматически вызывает `dm.refresh_market(MARKET_SNAPSHOT_DATE, MARKET_EXPECTED_GAMES)`;
   - частичное заполнение (`0 < count != expected`) — логирует статус ожидания без порчи витрины.
