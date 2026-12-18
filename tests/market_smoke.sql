\set ON_ERROR_STOP on

-- Run against an empty test database initialized with 00..50.
BEGIN;

\ir market_demo.sql

SET LOCAL ROLE steam_loader;
SELECT dm.refresh_market('2025-03-13', 4);
SELECT dm.refresh_market('2025-03-13', 4);
RESET ROLE;

DO $$
DECLARE
    rpg integer;
    actual numeric;
BEGIN
    IF (SELECT count(*) FROM dm.fact_market_snapshot) <> 4 THEN
        RAISE EXCEPTION 'Invalid fact grain after replay';
    END IF;
    IF (SELECT count(*) FROM dm.bridge_game_genre) <> 3
       OR (SELECT count(DISTINCT developer_id) FROM dm.bridge_market_developer) <> 1 THEN
        RAISE EXCEPTION 'Invalid genre or developer bridge';
    END IF;

    SELECT genre_key INTO rpg FROM dm.dim_genre WHERE genre_name = 'RPG';
    IF (SELECT array_agg(appid) FROM dm.market_games('2025-03-13', NULL, rpg))
         IS DISTINCT FROM ARRAY[1] THEN
        RAISE EXCEPTION 'RPG filter included an unrelated or unmatched game';
    END IF;
    IF EXISTS (
        SELECT 1 FROM dm.market_games('2025-03-13') m
        WHERE (m.appid, coalesce(m.price_segment, 'missing')) NOT IN
              ((1, '0-5'), (2, '5-10'), (3, 'missing'), (5, 'free'))
    ) THEN
        RAISE EXCEPTION 'Invalid price bucket';
    END IF;

    SELECT round(100.0 * sum(positive) / sum(positive + negative), 2)
    INTO actual FROM dm.market_games('2025-03-13');
    IF actual IS DISTINCT FROM 82.73::numeric THEN
        RAISE EXCEPTION 'Invalid positive ratio, got %', actual;
    END IF;

    BEGIN
        PERFORM dm.refresh_market('2025-03-13', 5);
        RAISE EXCEPTION 'The refresh accepted an incomplete catalogue';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'DDS catalogue contains 4 games, expected 5' THEN RAISE; END IF;
    END;
    BEGIN
        PERFORM dm.refresh_market('2025-03-14', 4);
        RAISE EXCEPTION 'The refresh accepted another snapshot date';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'The current market model supports one catalogue snapshot' THEN RAISE; END IF;
    END;
END
$$;

SET LOCAL ROLE steam_bi;
SELECT count(*) AS smoke_market_games FROM dm.market_games('2025-03-13');
DO $$
BEGIN
    IF has_function_privilege('dm.refresh_market(date, bigint)', 'EXECUTE')
       OR has_schema_privilege('dds', 'USAGE') THEN
        RAISE EXCEPTION 'The BI role has write or DDS access';
    END IF;
END
$$;
RESET ROLE;

ROLLBACK;
\echo Market smoke checks passed
