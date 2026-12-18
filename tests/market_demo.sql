-- Synthetic fixture shared by the demo and rollback-only smoke test.
-- Load only in an empty test database.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM dds.game) OR EXISTS (SELECT 1 FROM dm.fact_market_snapshot) THEN
        RAISE EXCEPTION 'The demo requires an empty DDS catalogue and market fact';
    END IF;
END
$$;

INSERT INTO dds.game (appid, name, release_date, price, positive, negative, is_catalog)
VALUES (1, 'Demo Alpha', '1997-06-30', 5.00, 90, 10, true),
       (2, 'Demo Beta', '2020-06-01', 5.01, 1, 9, true),
       (3, 'Demo Gamma', NULL, NULL, NULL, NULL, true),
       (4, 'Demo unmatched', NULL, 0, 100, 0, false),
       (5, 'Demo Delta', '2020-06-01', 0, 0, 0, true);

INSERT INTO dds.genre (name) VALUES ('Action'), ('RPG');
INSERT INTO dds.game_genre (appid, genre_id)
SELECT appid, g.genre_id
FROM (VALUES (1, 'Action'), (1, 'RPG'), (2, 'Action'), (4, 'RPG')) AS x(appid, name)
JOIN dds.genre g USING (name);

INSERT INTO dds.developer (name) VALUES ('Demo Studio');
INSERT INTO dds.game_developer (appid, developer_id)
SELECT appid, developer_id FROM (VALUES (1), (2)) x(appid) CROSS JOIN dds.developer;

SELECT dm.refresh_market('2025-03-13', 4);

INSERT INTO dm.dim_language (language_name) VALUES ('english');
INSERT INTO dm.fact_review_daily (
    review_date_key, game_key, language_key, reviews_count, positive_count, negative_count
)
SELECT x.date_key, g.game_key, l.language_key, x.pos + x.neg, x.pos, x.neg
FROM (VALUES (20211230, 1, 8, 2), (20221001, 1, 3, 1), (20221001, 2, 1, 3))
    AS x(date_key, appid, pos, neg)
JOIN dm.dim_game g ON g.appid = x.appid
CROSS JOIN dm.dim_language l WHERE l.language_name = 'english';
