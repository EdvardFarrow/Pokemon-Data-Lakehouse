{{ config(
    materialized='view'
) }}

SELECT
    f.card_id,
    d.name AS pokemon_name,
    d.set_name,
    d.set_series,
    d.rarity,
    d.artist,
    toStartOfDay(parseDateTimeBestEffort(f.timestamp)) AS trade_date,
    f.market_name,
    min(f.price_usd) AS low_price,
    max(f.price_usd) AS high_price,
    avg(f.price_usd) AS avg_price,
    count() AS ticks_count
FROM {{ source('pokemon_raw', 'raw_prices_s3') }} AS f
JOIN {{ source('pokemon_raw', 'dim_pokemon_cards') }} AS d 
    ON f.card_id = d.card_id
GROUP BY 
    f.card_id, 
    d.name, 
    d.set_name, 
    d.set_series, 
    d.rarity, 
    d.artist, 
    trade_date, 
    f.market_name