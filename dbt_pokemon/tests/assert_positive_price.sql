-- This query searches for cards with a negative price.
-- Ideally, it should return 0 rows.    

SELECT
    card_id,
    trade_date,
    market_name,
    avg_price
FROM {{ ref('dwh_tcgplayer_daily_prices') }}
WHERE avg_price < 0