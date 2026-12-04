-- ============================================================================
-- Н1. Слой DM (витрины)
-- ----------------------------------------------------------------------------
-- Две витрины по схеме "звезда":
--   1) рынок   — dm.fact_market_snapshot, зерно: игра × дата снимка каталога;
--   2) отзывы  — dm.fact_review_daily,   зерно: дата × игра × язык.
--
-- Важно (К3): у игры несколько жанров, поэтому общие итоги нельзя считать
-- простым JOIN с измерением жанров — игра задвоится. Для этого есть
-- dm.bridge_game_genre и правило COUNT(DISTINCT game_key).
--
-- Контракт витрин — базовая версия для согласования с Кириллом (К3/К4).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Измерение: даты
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.dim_date (
    date_key        INTEGER PRIMARY KEY,          -- YYYYMMDD
    full_date       DATE     NOT NULL UNIQUE,
    year            SMALLINT NOT NULL,
    quarter         SMALLINT NOT NULL,
    month           SMALLINT NOT NULL,
    day             SMALLINT NOT NULL,
    iso_week        SMALLINT NOT NULL,
    day_of_week     SMALLINT NOT NULL,            -- 1 = понедельник (ISODOW)
    is_weekend      BOOLEAN  NOT NULL
);

COMMENT ON TABLE dm.dim_date IS
    'Календарь. Заполняется функцией dm.fill_dim_date()';

CREATE OR REPLACE FUNCTION dm.fill_dim_date(p_from DATE, p_to DATE)
RETURNS void
LANGUAGE sql
AS $$
    WITH days AS (
        SELECT g::date AS full_date
        FROM generate_series(p_from::timestamp, p_to::timestamp, interval '1 day') AS g
    )
    INSERT INTO dm.dim_date (
        date_key, full_date, year, quarter, month, day, iso_week, day_of_week, is_weekend
    )
    SELECT
        to_char(full_date, 'YYYYMMDD')::integer,
        full_date,
        EXTRACT(YEAR FROM full_date)::smallint,
        EXTRACT(QUARTER FROM full_date)::smallint,
        EXTRACT(MONTH FROM full_date)::smallint,
        EXTRACT(DAY FROM full_date)::smallint,
        EXTRACT(WEEK FROM full_date)::smallint,
        EXTRACT(ISODOW FROM full_date)::smallint,
        EXTRACT(ISODOW FROM full_date) IN (6, 7)
    FROM days
    ON CONFLICT (date_key) DO NOTHING;
$$;

COMMENT ON FUNCTION dm.fill_dim_date(DATE, DATE) IS
    'Идемпотентно заполняет dm.dim_date за указанный диапазон';

SELECT dm.fill_dim_date('2003-09-12', '2030-12-31');  -- от запуска Steam до запаса на будущее

-- ----------------------------------------------------------------------------
-- Измерение: ценовые сегменты
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.dim_price_segment (
    price_segment_key   SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    label               TEXT NOT NULL UNIQUE,
    min_price           NUMERIC(10, 2),
    max_price           NUMERIC(10, 2)
);

COMMENT ON TABLE dm.dim_price_segment IS
    'Ценовые сегменты для анализа рынка (К1/К3)';

INSERT INTO dm.dim_price_segment (label, min_price, max_price) VALUES
    ('free',   0.00,   0.00),
    ('0-5',    0.01,   5.00),
    ('5-10',   5.01,  10.00),
    ('10-20', 10.01,  20.00),
    ('20-50', 20.01,  50.00),
    ('50+',   50.01,   NULL)
ON CONFLICT (label) DO NOTHING;

-- ----------------------------------------------------------------------------
-- Измерение: игры
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.dim_game (
    game_key            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    appid               INTEGER NOT NULL UNIQUE,
    name                TEXT,
    release_date        DATE,
    release_year        SMALLINT,
    price               NUMERIC(10, 2),
    price_segment_key   SMALLINT REFERENCES dm.dim_price_segment (price_segment_key),
    owners_min          INTEGER,
    owners_max          INTEGER,
    positive            INTEGER,
    negative            INTEGER,
    is_catalog          BOOLEAN NOT NULL DEFAULT TRUE
);

COMMENT ON TABLE dm.dim_game IS
    'Измерение игр: appid -> суррогатный game_key';

CREATE INDEX IF NOT EXISTS ix_dim_game_release_year
    ON dm.dim_game (release_year);
CREATE INDEX IF NOT EXISTS ix_dim_game_price_segment
    ON dm.dim_game (price_segment_key);

-- ----------------------------------------------------------------------------
-- Измерение: жанры
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.dim_genre (
    genre_key   SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    genre_name  TEXT NOT NULL UNIQUE
);

-- ----------------------------------------------------------------------------
-- Измерение: языки отзывов
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.dim_language (
    language_key    SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    language_name   VARCHAR(32) NOT NULL UNIQUE
);

-- ----------------------------------------------------------------------------
-- Мост: игра — жанр
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.bridge_game_genre (
    game_key    BIGINT   NOT NULL REFERENCES dm.dim_game (game_key) ON DELETE CASCADE,
    genre_key   SMALLINT NOT NULL REFERENCES dm.dim_genre (genre_key) ON DELETE CASCADE,
    PRIMARY KEY (game_key, genre_key)
);

COMMENT ON TABLE dm.bridge_game_genre IS
    'Мост M:N для жанров. Итоги по жанрам считать только через COUNT(DISTINCT game_key), иначе игра с N жанрами задвоит сумму';

-- ----------------------------------------------------------------------------
-- Факт: снимок рынка
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.fact_market_snapshot (
    game_key            BIGINT   NOT NULL REFERENCES dm.dim_game (game_key),
    snapshot_date_key   INTEGER  NOT NULL REFERENCES dm.dim_date (date_key),
    price_segment_key   SMALLINT REFERENCES dm.dim_price_segment (price_segment_key),
    price               NUMERIC(10, 2),
    discount            SMALLINT,
    owners_min          INTEGER,
    owners_max          INTEGER,
    positive            INTEGER,
    negative            INTEGER,
    pct_pos_total       SMALLINT,
    num_reviews_total   INTEGER,
    peak_ccu            INTEGER,
    average_playtime_forever INTEGER,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (game_key, snapshot_date_key)
);

COMMENT ON TABLE dm.fact_market_snapshot IS
    'Зерно: игра × дата снимка каталога. Сейчас каталог — один снимок (март 2025), поэтому одна строка на игру';

CREATE INDEX IF NOT EXISTS ix_fact_market_date
    ON dm.fact_market_snapshot (snapshot_date_key);
CREATE INDEX IF NOT EXISTS ix_fact_market_price_segment
    ON dm.fact_market_snapshot (price_segment_key);

-- ----------------------------------------------------------------------------
-- Факт: отзывы по дням
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dm.fact_review_daily (
    review_date_key         INTEGER  NOT NULL REFERENCES dm.dim_date (date_key),
    game_key                BIGINT   NOT NULL REFERENCES dm.dim_game (game_key),
    language_key            SMALLINT NOT NULL REFERENCES dm.dim_language (language_key),
    reviews_count           INTEGER  NOT NULL,
    positive_count          INTEGER  NOT NULL,
    negative_count          INTEGER  NOT NULL,
    avg_playtime_at_review  NUMERIC(12, 2),
    sum_votes_up            BIGINT,
    sum_comments            BIGINT,
    loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (review_date_key, game_key, language_key)
);

COMMENT ON TABLE dm.fact_review_daily IS
    'Зерно: дата создания отзыва × игра × язык. Основа для динамики оценок и качества (Н4)';

CREATE INDEX IF NOT EXISTS ix_fact_review_game
    ON dm.fact_review_daily (game_key);
CREATE INDEX IF NOT EXISTS ix_fact_review_language
    ON dm.fact_review_daily (language_key);
