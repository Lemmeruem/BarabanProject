WITH games AS MATERIALIZED (
    SELECT * FROM dm.market_games(%(snapshot)s, %(year)s, %(genre)s, %(segment)s)
), totals AS (
    SELECT count(*) AS games,
           (SELECT count(DISTINCT b.developer_id)
            FROM games x JOIN dm.bridge_market_developer b USING (game_key)) AS studios,
           count(*) FILTER (WHERE price IS NOT NULL) AS priced_games,
           count(*) FILTER (WHERE price = 0) AS free_games,
           round((percentile_cont(0.5) WITHIN GROUP (ORDER BY price)
                  FILTER (WHERE price > 0))::numeric, 2) AS median_price,
           coalesce(sum(positive::bigint + negative::bigint), 0) AS catalog_ratings,
           100.0 * sum(positive) / nullif(sum(positive::bigint + negative::bigint), 0) AS catalog_positive_pct
    FROM games
), releases AS (
    SELECT release_year AS year, count(*) AS games FROM games
    GROUP BY release_year
), genres AS (
    SELECT coalesce(d.genre_name, 'Жанр не указан') AS genre, count(*) AS games
    FROM games g
    LEFT JOIN dm.bridge_game_genre b ON b.game_key = g.game_key
                                   AND (%(genre)s::integer IS NULL OR b.genre_key = %(genre)s)
    LEFT JOIN dm.dim_genre d ON d.genre_key = b.genre_key
    GROUP BY d.genre_name
), prices AS (
    SELECT coalesce(price_segment, 'Цена не указана') AS segment, count(*) AS games,
           coalesce(sum(positive::bigint + negative::bigint), 0) AS ratings,
           100.0 * sum(positive) / nullif(sum(positive::bigint + negative::bigint), 0) AS positive_pct
    FROM games GROUP BY price_segment
), reviews AS (
    SELECT d.year, sum(f.reviews_count) AS reviews,
           sum(f.positive_count::bigint + f.negative_count::bigint) AS valid_votes,
           100.0 * sum(f.positive_count)
                 / nullif(sum(f.positive_count::bigint + f.negative_count::bigint), 0) AS positive_pct
    FROM games g
    JOIN dm.fact_review_daily f ON f.game_key = g.game_key
    JOIN dm.dim_date d ON d.date_key = f.review_date_key
    WHERE d.full_date >= %(review_from)s AND d.full_date <= %(review_to)s
    GROUP BY d.year
)
SELECT jsonb_build_object(
    'totals', to_jsonb(totals),
    'releases', coalesce((SELECT jsonb_agg(r ORDER BY r.year NULLS LAST) FROM releases r), '[]'::jsonb),
    'genres', coalesce((SELECT jsonb_agg(g ORDER BY g.games DESC, g.genre) FROM genres g), '[]'::jsonb),
    'prices', coalesce((SELECT jsonb_agg(p ORDER BY p.segment) FROM prices p), '[]'::jsonb),
    'reviews', coalesce((SELECT jsonb_agg(r ORDER BY r.year) FROM reviews r), '[]'::jsonb)
) AS report
FROM totals;
