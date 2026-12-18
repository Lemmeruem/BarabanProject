-- K4. Install after 40_dm.sql. The caller publishes an already accepted catalogue.
BEGIN;

CREATE TABLE IF NOT EXISTS dm.bridge_market_developer (
    game_key bigint NOT NULL REFERENCES dm.dim_game (game_key) ON DELETE CASCADE,
    developer_id integer NOT NULL,
    developer_name text NOT NULL,
    PRIMARY KEY (game_key, developer_id)
);

CREATE OR REPLACE FUNCTION dm.refresh_market(p_snapshot_date date, p_expected_games bigint)
RETURNS bigint
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_date_key integer;
    v_count bigint;
BEGIN
    IF p_snapshot_date IS NULL OR p_expected_games IS NULL OR p_expected_games < 1 THEN
        RAISE EXCEPTION 'A snapshot date and positive expected game count are required';
    END IF;

    -- Serialize market refreshes. Freeze the four source tables while reading
    -- a completed catalogue, so all dimensions and facts see the same version.
    LOCK TABLE dm.fact_market_snapshot IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE dds.game, dds.genre, dds.game_genre,
               dds.developer, dds.game_developer IN SHARE MODE;

    SELECT count(*) INTO v_count FROM dds.game WHERE is_catalog;
    IF v_count <> p_expected_games THEN
        RAISE EXCEPTION 'DDS catalogue contains % games, expected %', v_count, p_expected_games;
    END IF;

    PERFORM dm.fill_dim_date(p_snapshot_date, p_snapshot_date);
    SELECT date_key INTO STRICT v_date_key FROM dm.dim_date WHERE full_date = p_snapshot_date;
    IF EXISTS (SELECT 1 FROM dm.fact_market_snapshot WHERE snapshot_date_key <> v_date_key) THEN
        RAISE EXCEPTION 'The current market model supports one catalogue snapshot';
    END IF;

    INSERT INTO dm.dim_game (appid, name, release_date, release_year, price,
                             price_segment_key, owners_min, owners_max, positive, negative, is_catalog)
    SELECT g.appid, g.name, g.release_date, extract(year FROM g.release_date)::smallint, g.price,
           p.price_segment_key, g.estimated_owners_min, g.estimated_owners_max,
           g.positive, g.negative, true
    FROM dds.game g
    LEFT JOIN dm.dim_price_segment p ON (p.min_price IS NULL OR g.price >= p.min_price)
                                   AND (p.max_price IS NULL OR g.price <= p.max_price)
                                   AND g.price >= 0
    WHERE g.is_catalog
    ON CONFLICT (appid) DO UPDATE SET
        name = EXCLUDED.name, release_date = EXCLUDED.release_date, release_year = EXCLUDED.release_year,
        price = EXCLUDED.price, price_segment_key = EXCLUDED.price_segment_key,
        owners_min = EXCLUDED.owners_min, owners_max = EXCLUDED.owners_max,
        positive = EXCLUDED.positive, negative = EXCLUDED.negative, is_catalog = true;

    INSERT INTO dm.dim_genre (genre_name)
    SELECT name FROM dds.genre WHERE btrim(name) <> ''
    ON CONFLICT (genre_name) DO NOTHING;

    -- The genre bridge belongs to the market snapshot. Other stars can still
    -- refer to the shared dimensions. Neither their rows nor keys are removed.
    DELETE FROM dm.bridge_game_genre;
    INSERT INTO dm.bridge_game_genre (game_key, genre_key)
    SELECT g.game_key, dg.genre_key
    FROM dds.game_genre x
    JOIN dds.game src ON src.appid = x.appid AND src.is_catalog
    JOIN dm.dim_game g ON g.appid = x.appid
    JOIN dds.genre s ON s.genre_id = x.genre_id
    JOIN dm.dim_genre dg ON dg.genre_name = s.name
    WHERE btrim(s.name) <> '';

    DELETE FROM dm.bridge_market_developer;
    INSERT INTO dm.bridge_market_developer (game_key, developer_id, developer_name)
    SELECT g.game_key, d.developer_id, d.name
    FROM dds.game_developer x
    JOIN dds.game src ON src.appid = x.appid AND src.is_catalog
    JOIN dm.dim_game g ON g.appid = x.appid
    JOIN dds.developer d ON d.developer_id = x.developer_id
    WHERE btrim(d.name) <> '';

    DELETE FROM dm.fact_market_snapshot f
    USING dm.dim_game g
    WHERE f.game_key = g.game_key AND f.snapshot_date_key = v_date_key
      AND NOT EXISTS (SELECT 1 FROM dds.game s WHERE s.appid = g.appid AND s.is_catalog);

    INSERT INTO dm.fact_market_snapshot AS f (
        game_key, snapshot_date_key, price_segment_key, price, discount,
        owners_min, owners_max, positive, negative, pct_pos_total, num_reviews_total,
        peak_ccu, average_playtime_forever
    )
    SELECT g.game_key, v_date_key, g.price_segment_key, s.price, s.discount,
           s.estimated_owners_min, s.estimated_owners_max, s.positive, s.negative,
           s.pct_pos_total, s.num_reviews_total, s.peak_ccu, s.average_playtime_forever
    FROM dds.game s JOIN dm.dim_game g USING (appid)
    WHERE s.is_catalog
    ON CONFLICT (game_key, snapshot_date_key) DO UPDATE SET
        price_segment_key = EXCLUDED.price_segment_key, price = EXCLUDED.price,
        discount = EXCLUDED.discount, owners_min = EXCLUDED.owners_min, owners_max = EXCLUDED.owners_max,
        positive = EXCLUDED.positive, negative = EXCLUDED.negative, pct_pos_total = EXCLUDED.pct_pos_total,
        num_reviews_total = EXCLUDED.num_reviews_total, peak_ccu = EXCLUDED.peak_ccu,
        average_playtime_forever = EXCLUDED.average_playtime_forever, loaded_at = now()
    WHERE (f.price_segment_key, f.price, f.discount, f.owners_min, f.owners_max, f.positive,
           f.negative, f.pct_pos_total, f.num_reviews_total, f.peak_ccu, f.average_playtime_forever)
       IS DISTINCT FROM
          (EXCLUDED.price_segment_key, EXCLUDED.price, EXCLUDED.discount, EXCLUDED.owners_min,
           EXCLUDED.owners_max, EXCLUDED.positive, EXCLUDED.negative, EXCLUDED.pct_pos_total,
           EXCLUDED.num_reviews_total, EXCLUDED.peak_ccu, EXCLUDED.average_playtime_forever);

    RETURN v_count;
END;
$$;

REVOKE EXECUTE ON FUNCTION dm.refresh_market(date, bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION dm.refresh_market(date, bigint) TO steam_loader;

CREATE OR REPLACE FUNCTION dm.market_games(
    p_snapshot_date date, p_release_year integer DEFAULT NULL,
    p_genre_key integer DEFAULT NULL, p_price_segment_key integer DEFAULT NULL
)
RETURNS TABLE (
    game_key bigint, appid integer, game_name text, release_year smallint,
    price numeric, price_segment text, positive integer, negative integer
)
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
    SELECT f.game_key, g.appid, g.name, g.release_year,
           CASE WHEN f.price >= 0 THEN f.price END, p.label,
           CASE WHEN f.positive >= 0 AND f.negative >= 0 THEN f.positive END,
           CASE WHEN f.positive >= 0 AND f.negative >= 0 THEN f.negative END
    FROM dm.fact_market_snapshot f
    JOIN dm.dim_date d ON d.date_key = f.snapshot_date_key
    JOIN dm.dim_game g ON g.game_key = f.game_key
    LEFT JOIN dm.dim_price_segment p ON p.price_segment_key = f.price_segment_key
    WHERE d.full_date = p_snapshot_date
      AND (p_release_year IS NULL OR g.release_year = p_release_year)
      AND (p_price_segment_key IS NULL OR f.price_segment_key = p_price_segment_key)
      AND (p_genre_key IS NULL OR EXISTS (
          SELECT 1 FROM dm.bridge_game_genre bg
          WHERE bg.game_key = f.game_key AND bg.genre_key = p_genre_key
      ));
$$;

REVOKE EXECUTE ON FUNCTION dm.market_games(date, integer, integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION dm.market_games(date, integer, integer, integer) TO steam_bi, steam_loader;
GRANT SELECT ON dm.bridge_market_developer TO steam_bi;
GRANT SELECT, INSERT, DELETE ON dm.bridge_market_developer TO steam_loader;

COMMIT;
