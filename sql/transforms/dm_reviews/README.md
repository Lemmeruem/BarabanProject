# SQL-обновление витрины отзывов DM (контракт для Н4 Никиты)

Поместите сюда идемпотентные SQL-файлы (`*.sql`) для наполнения/обновления `dm.dim_language` и `dm.fact_review_daily` (например, `01_refresh_review_daily.sql`).

Airflow DAG `steam_dwh_batch_pipeline` (задача `refresh_dm_reviews`) выполняет все `*.sql` в алфавитном порядке в одной транзакции PostgreSQL под ролью `steam_loader` и поддерживает параметры `:batch_id` / `%(batch_id)s`, `%(row_seq_from)s`, `%(row_seq_to)s`, `%(rg_from)s`, `%(rg_to)s`.

Пока папка пуста (нет `*.sql`), задача логирует `[PENDING N4]`, проверяет наличие `dm.fact_review_daily` и успешно завершается.
