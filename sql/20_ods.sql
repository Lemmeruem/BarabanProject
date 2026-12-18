-- ============================================================================
-- Н1. Слой ODS
-- ----------------------------------------------------------------------------
-- Типизированное отражение RAW: те же данные, но с правильными типами
-- PostgreSQL. Дедупликация и разбор списков здесь НЕ выполняются — это DDS.
--
-- Таблицы разделены по типу записи (game/review), как рекомендует
-- спецификация Л2 (раздел 4.2 "Маршрутизация в батче").
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Каталог игр
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ods.games (
    row_seq                 BIGINT      NOT NULL,
    appid                   INTEGER     PRIMARY KEY,
    name                    TEXT,
    release_date            DATE,
    required_age            INTEGER,
    price                   NUMERIC(10, 2),
    dlc_count               INTEGER,
    detailed_description    TEXT,
    about_the_game          TEXT,
    short_description       TEXT,
    reviews                 TEXT,
    header_image            TEXT,
    website                 TEXT,
    support_url             TEXT,
    support_email           TEXT,
    windows                 BOOLEAN,
    mac                     BOOLEAN,
    linux                   BOOLEAN,
    metacritic_score        INTEGER,
    metacritic_url          TEXT,
    achievements            INTEGER,
    recommendations         INTEGER,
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
    user_score              INTEGER,
    score_rank              DOUBLE PRECISION,
    positive                INTEGER,
    negative                INTEGER,
    estimated_owners        VARCHAR(64),
    average_playtime_forever    INTEGER,
    average_playtime_2weeks     INTEGER,
    median_playtime_forever     INTEGER,
    median_playtime_2weeks      INTEGER,
    discount                INTEGER,
    peak_ccu                INTEGER,
    tags                    TEXT,
    pct_pos_total           INTEGER,
    num_reviews_total       INTEGER,
    pct_pos_recent          INTEGER,
    num_reviews_recent      INTEGER,
    event_ts                TIMESTAMP,
    load_id                 BIGINT      NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE ods.games IS
    'Типизированный каталог игр (94 948 строк), один ряд на appid';

-- ----------------------------------------------------------------------------
-- Отзывы
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ods.reviews (
    row_seq                 BIGINT      PRIMARY KEY,
    recommendationid        BIGINT      NOT NULL,
    appid                   INTEGER,
    game                    TEXT,
    author_steamid          BIGINT,
    author_num_games_owned  INTEGER,
    author_num_reviews      INTEGER,
    author_playtime_forever INTEGER,
    author_playtime_last_two_weeks INTEGER,
    author_playtime_at_review      INTEGER,
    author_last_played      TIMESTAMP,
    language                VARCHAR(32),
    review                  TEXT,
    timestamp_created       TIMESTAMP   NOT NULL,
    timestamp_updated       TIMESTAMP,
    voted_up                BOOLEAN     NOT NULL,
    votes_up                INTEGER,
    votes_funny             BIGINT,
    weighted_vote_score     DOUBLE PRECISION,
    comment_count           BIGINT,
    steam_purchase          BOOLEAN,
    received_for_free       BOOLEAN,
    written_during_early_access BOOLEAN,
    hidden_in_steam_china   BOOLEAN,
    event_ts                TIMESTAMP,
    load_id                 BIGINT      NOT NULL,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE ods.reviews IS
    'Типизированные отзывы (14.8 млн строк). Дубли recommendationid сохранены до DDS';
COMMENT ON COLUMN ods.reviews.recommendationid IS
    'ID отзыва Steam; в источнике 46 063 дубля, уникальность обеспечивается в dds.review';
COMMENT ON COLUMN ods.reviews.author_steamid IS
    'SteamID64 с потерей младших битов в источнике (double > 2^53), не является точным ключом';

CREATE INDEX IF NOT EXISTS ix_ods_reviews_appid
    ON ods.reviews (appid);
CREATE INDEX IF NOT EXISTS ix_ods_reviews_recommendationid
    ON ods.reviews (recommendationid);
CREATE INDEX IF NOT EXISTS ix_ods_reviews_timestamp_created
    ON ods.reviews (timestamp_created);

-- Примечание: при массовой загрузке индексы можно снять и пересоздать после
-- COPY (Н5), но для батчей 100–500 тыс. строк они дают приемлемую скорость.
