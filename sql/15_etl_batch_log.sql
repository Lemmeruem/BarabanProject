-- ============================================================================
-- Л3. Журнал пакетов загрузки ETL (raw.load_batch)
-- ----------------------------------------------------------------------------
-- Дополняет DDL слоя RAW (sql/10_raw.sql ссылается на raw.load_batch в
-- комментарии к raw.steam_unified.load_id).
--
-- Хранит статус каждого пакета загрузки из data/processed/steam_unified.parquet
-- и обеспечивает возобновляемость (--mode next) и идемпотентный повтор
-- (--mode replay).
-- ============================================================================

CREATE TABLE IF NOT EXISTS raw.load_batch (
    batch_id            BIGSERIAL       PRIMARY KEY,
    source_file         TEXT            NOT NULL,
    rg_from             INTEGER         NOT NULL,
    rg_to               INTEGER         NOT NULL,
    row_seq_from        BIGINT          NOT NULL,
    row_seq_to          BIGINT          NOT NULL,
    status              VARCHAR(16)     NOT NULL,
    is_replay           BOOLEAN         NOT NULL DEFAULT false,
    started_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ,
    duration_sec        DOUBLE PRECISION,
    rows_read           BIGINT          NOT NULL DEFAULT 0,
    rows_games          BIGINT          NOT NULL DEFAULT 0,
    rows_reviews        BIGINT          NOT NULL DEFAULT 0,
    nul_bytes_replaced  BIGINT          NOT NULL DEFAULT 0,
    error_message       TEXT,
    CONSTRAINT chk_load_batch_status
        CHECK (status IN ('running', 'success', 'failed')),
    CONSTRAINT chk_load_batch_rg_range
        CHECK (rg_from >= 0 AND rg_to >= rg_from),
    CONSTRAINT chk_load_batch_seq_range
        CHECK (row_seq_from >= 1 AND row_seq_to >= row_seq_from)
);

CREATE INDEX IF NOT EXISTS ix_raw_load_batch_status_seq
    ON raw.load_batch (status, row_seq_to DESC);

CREATE INDEX IF NOT EXISTS ix_raw_load_batch_rg_range
    ON raw.load_batch (rg_from, rg_to);

COMMENT ON TABLE raw.load_batch IS
    'Журнал пакетов пакетной загрузки Л3 из steam_unified.parquet в RAW/ODS';
COMMENT ON COLUMN raw.load_batch.batch_id IS
    'Уникальный ID пакета (соответствует полю load_id в raw.steam_unified, ods.games, ods.reviews)';
COMMENT ON COLUMN raw.load_batch.rg_from IS
    'Начальный индекс row group Parquet (включительно, 0-based)';
COMMENT ON COLUMN raw.load_batch.rg_to IS
    'Конечный индекс row group Parquet (включительно, 0-based)';
COMMENT ON COLUMN raw.load_batch.row_seq_from IS
    'Начальный сквозной номер строки row_seq в пакете (включительно)';
COMMENT ON COLUMN raw.load_batch.row_seq_to IS
    'Конечный сквозной номер строки row_seq в пакете (включительно)';
COMMENT ON COLUMN raw.load_batch.status IS
    'Состояние пакета: running | success | failed';
COMMENT ON COLUMN raw.load_batch.nul_bytes_replaced IS
    'Количество заменённых NUL-байтов (\\x00) при сериализации строк для PostgreSQL COPY';
