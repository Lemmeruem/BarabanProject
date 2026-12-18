-- ============================================================================
-- Н1. Слой RAW
-- ----------------------------------------------------------------------------
-- Одна таблица-зеркало файла data/processed/steam_unified.parquet (72 колонки)
-- плюс технические поля загрузчика.
--
-- Принципы:
--   * все бизнес-поля хранятся как TEXT — RAW не должен падать из-за формата;
--   * типизация, очистка и разбор Python-списков выполняются в ODS/DDS (Н3);
--   * строки game и review лежат в одной таблице, различаются record_type;
--   * идемпотентность обеспечивает журнал пакетов Л3 (load_id + row_seq),
--     поэтому PK/индексов здесь нет — они замедлят COPY.
--
-- Ориентир объёма: 14 900 382 строк (94 948 game + 14 805 434 review).
-- ============================================================================

CREATE TABLE IF NOT EXISTS raw.steam_unified (
    -- технические поля загрузчика
    load_id                 BIGINT      NOT NULL,
    row_seq                 BIGINT      NOT NULL,
    record_type             TEXT        NOT NULL,
    -- общие поля
    appid                   TEXT,
    event_ts                TEXT,
    -- поля каталога игр (record_type = 'game')
    name                    TEXT,
    release_date            TEXT,
    required_age            TEXT,
    price                   TEXT,
    dlc_count               TEXT,
    detailed_description    TEXT,
    about_the_game          TEXT,
    short_description       TEXT,
    reviews                 TEXT,
    header_image            TEXT,
    website                 TEXT,
    support_url             TEXT,
    support_email           TEXT,
    windows                 TEXT,
    mac                     TEXT,
    linux                   TEXT,
    metacritic_score        TEXT,
    metacritic_url          TEXT,
    achievements            TEXT,
    recommendations         TEXT,
    notes                   TEXT,
    supported_languages     TEXT,
    full_audio_languages    TEXT,
    packages                TEXT,
    developers              TEXT,
    publishers              TEXT,
    categories              TEXT,
    genres                  TEXT,
    screenshots             TEXT,
    movies                  TEXT,
    user_score              TEXT,
    score_rank              TEXT,
    positive                TEXT,
    negative                TEXT,
    estimated_owners        TEXT,
    average_playtime_forever    TEXT,
    average_playtime_2weeks     TEXT,
    median_playtime_forever     TEXT,
    median_playtime_2weeks      TEXT,
    discount                TEXT,
    peak_ccu                TEXT,
    tags                    TEXT,
    pct_pos_total           TEXT,
    num_reviews_total       TEXT,
    pct_pos_recent          TEXT,
    num_reviews_recent      TEXT,
    -- поля отзывов (record_type = 'review')
    recommendationid        TEXT,
    game                    TEXT,
    author_steamid          TEXT,
    author_num_games_owned  TEXT,
    author_num_reviews      TEXT,
    author_playtime_forever TEXT,
    author_playtime_last_two_weeks TEXT,
    author_playtime_at_review     TEXT,
    author_last_played      TEXT,
    language                TEXT,
    review                  TEXT,
    timestamp_created       TEXT,
    timestamp_updated       TEXT,
    voted_up                TEXT,
    votes_up                TEXT,
    votes_funny             TEXT,
    weighted_vote_score     TEXT,
    comment_count           TEXT,
    steam_purchase          TEXT,
    received_for_free       TEXT,
    written_during_early_access TEXT,
    hidden_in_steam_china   TEXT,
    -- метаданные загрузки
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_file             TEXT
);

COMMENT ON TABLE raw.steam_unified IS
    'Сырые строки единого Parquet: каталог и отзывы в одной таблице, все бизнес-поля TEXT';

COMMENT ON COLUMN raw.steam_unified.load_id IS
    'Номер пакета загрузки из журнала Л3 (raw.load_batch)';
COMMENT ON COLUMN raw.steam_unified.row_seq IS
    'Сквозной номер строки из Parquet (1..N), ключ возобновления загрузки';
COMMENT ON COLUMN raw.steam_unified.record_type IS
    'Тип записи: game или review';
COMMENT ON COLUMN raw.steam_unified.event_ts IS
    'Унифицированная метка времени: release_date для game, timestamp_created для review';
