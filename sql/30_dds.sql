-- ============================================================================
-- Н1. Слой DDS
-- ----------------------------------------------------------------------------
-- Интегрированная детальная модель. Здесь выполняются правила, которые нельзя
-- делать в ODS:
--   * дедупликация отзывов по recommendationid (приоритет timestamp_updated);
--   * разбор Python-списков developers/publishers/genres и dict tags;
--   * заглушки для "осиротевших" appid (отзывы без карточки в каталоге);
--   * разбор estimated_owners 'min - max' на min/max.
--
-- История изменений (SCD2) намеренно НЕ создаётся: в источнике нет истории,
-- каталог — снимок на март 2025 (см. план, Н2).
--
-- Модель — нормализованная (3НФ), а не Data Vault: команда оставила выбор
-- открытым, это базовая версия для согласования с Кириллом (К2).
-- Если К2 утвердит Data Vault — заменяются только dds-таблицы, контракты
-- витрин dm.* остаются прежними.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Игры: каталог + заглушки для appid, которые есть только в отзывах
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.game (
    appid                       INTEGER PRIMARY KEY,
    name                        TEXT,
    release_date                DATE,
    required_age                INTEGER,
    price                       NUMERIC(10, 2),
    dlc_count                   INTEGER,
    is_windows                  BOOLEAN,
    is_mac                      BOOLEAN,
    is_linux                    BOOLEAN,
    metacritic_score            INTEGER,
    metacritic_url              TEXT,
    achievements                INTEGER,
    recommendations             INTEGER,
    positive                    INTEGER,
    negative                    INTEGER,
    estimated_owners_raw        VARCHAR(64),
    estimated_owners_min        INTEGER,
    estimated_owners_max        INTEGER,
    average_playtime_forever    INTEGER,
    average_playtime_2weeks     INTEGER,
    median_playtime_forever     INTEGER,
    median_playtime_2weeks      INTEGER,
    discount                    INTEGER,
    peak_ccu                    INTEGER,
    pct_pos_total               INTEGER,
    num_reviews_total           INTEGER,
    pct_pos_recent              INTEGER,
    num_reviews_recent          INTEGER,
    user_score                  INTEGER,
    score_rank                  DOUBLE PRECISION,
    detailed_description        TEXT,
    about_the_game              TEXT,
    short_description           TEXT,
    header_image                TEXT,
    website                     TEXT,
    support_url                 TEXT,
    support_email               TEXT,
    notes                       TEXT,
    supported_languages         TEXT,
    full_audio_languages        TEXT,
    packages                    TEXT,
    press_reviews               TEXT,
    categories                  TEXT,
    screenshots                 TEXT,
    movies                      TEXT,
    is_catalog                  BOOLEAN     NOT NULL DEFAULT TRUE,
    load_id                     BIGINT,
    loaded_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE dds.game IS
    'Игры: 94 948 записей каталога + заглушки для appid из отзывов (is_catalog = false)';
COMMENT ON COLUMN dds.game.is_catalog IS
    'TRUE — карточка из games_march2025_full.csv, FALSE — игра восстановлена по названию из отзыва';
COMMENT ON COLUMN dds.game.estimated_owners_min IS
    'Нижняя граница диапазона estimated_owners, разобранного из строки вида ''0 - 20000''';
COMMENT ON COLUMN dds.game.estimated_owners_max IS
    'Верхняя граница диапазона estimated_owners';

-- ----------------------------------------------------------------------------
-- Отзывы: одна строка на recommendationid после дедупликации
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.review (
    recommendationid            BIGINT      PRIMARY KEY,
    appid                       INTEGER     NOT NULL REFERENCES dds.game (appid),
    game_name_raw               TEXT,
    author_steamid              BIGINT,
    author_num_games_owned      INTEGER,
    author_num_reviews          INTEGER,
    author_playtime_forever     INTEGER,
    author_playtime_last_two_weeks INTEGER,
    author_playtime_at_review   INTEGER,
    author_last_played          TIMESTAMP,
    language                    VARCHAR(32),
    review_text                 TEXT,
    created_at                  TIMESTAMP   NOT NULL,
    updated_at                  TIMESTAMP,
    voted_up                    BOOLEAN     NOT NULL,
    votes_up                    INTEGER,
    votes_funny                 BIGINT,
    weighted_vote_score         DOUBLE PRECISION,
    comment_count               BIGINT,
    steam_purchase              BOOLEAN,
    received_for_free           BOOLEAN,
    written_during_early_access BOOLEAN,
    hidden_in_steam_china       BOOLEAN,
    load_id                     BIGINT,
    loaded_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE dds.review IS
    'Отзывы после дедупликации: 14 805 434 строки Л2 -> ~14.76 млн уникальных recommendationid';
COMMENT ON COLUMN dds.review.recommendationid IS
    'Бизнес-ключ. Правило дедупликации: ROW_NUMBER() OVER (PARTITION BY recommendationid ORDER BY updated_at DESC NULLS LAST, created_at DESC) = 1';

CREATE INDEX IF NOT EXISTS ix_dds_review_appid
    ON dds.review (appid);
CREATE INDEX IF NOT EXISTS ix_dds_review_created_at
    ON dds.review (created_at);
CREATE INDEX IF NOT EXISTS ix_dds_review_language
    ON dds.review (language);

-- ----------------------------------------------------------------------------
-- Разработчики
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.developer (
    developer_id    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE
);

COMMENT ON TABLE dds.developer IS
    'Разработчики, разобранные из Python-списка developers в каталоге';

CREATE TABLE IF NOT EXISTS dds.game_developer (
    appid           INTEGER NOT NULL REFERENCES dds.game (appid) ON DELETE CASCADE,
    developer_id    INTEGER NOT NULL REFERENCES dds.developer (developer_id) ON DELETE CASCADE,
    PRIMARY KEY (appid, developer_id)
);

-- ----------------------------------------------------------------------------
-- Издатели
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.publisher (
    publisher_id    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE
);

COMMENT ON TABLE dds.publisher IS
    'Издатели, разобранные из Python-списка publishers в каталоге';

CREATE TABLE IF NOT EXISTS dds.game_publisher (
    appid           INTEGER NOT NULL REFERENCES dds.game (appid) ON DELETE CASCADE,
    publisher_id    INTEGER NOT NULL REFERENCES dds.publisher (publisher_id) ON DELETE CASCADE,
    PRIMARY KEY (appid, publisher_id)
);

-- ----------------------------------------------------------------------------
-- Жанры
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.genre (
    genre_id        SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE
);

COMMENT ON TABLE dds.genre IS
    'Жанры из Python-списка genres; у игры может быть несколько жанров';

CREATE TABLE IF NOT EXISTS dds.game_genre (
    appid           INTEGER  NOT NULL REFERENCES dds.game (appid) ON DELETE CASCADE,
    genre_id        SMALLINT NOT NULL REFERENCES dds.genre (genre_id) ON DELETE CASCADE,
    PRIMARY KEY (appid, genre_id)
);

-- ----------------------------------------------------------------------------
-- Теги
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dds.tag (
    tag_id          INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE
);

COMMENT ON TABLE dds.tag IS
    'Теги из Python-dict tags. Пустой tags в источнике записан как ''[]'', а не ''{}''';

CREATE TABLE IF NOT EXISTS dds.game_tag (
    appid           INTEGER NOT NULL REFERENCES dds.game (appid) ON DELETE CASCADE,
    tag_id          INTEGER NOT NULL REFERENCES dds.tag (tag_id) ON DELETE CASCADE,
    votes           INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (appid, tag_id)
);

COMMENT ON COLUMN dds.game_tag.votes IS
    'Вес тега (число голосов) из словаря tags каталога';
