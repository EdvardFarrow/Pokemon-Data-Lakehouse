{{ config(materialized='view') }}

SELECT
    card_id,
    parseDateTimeBestEffort(timestamp) AS price_timestamp,
    'tcgplayer' AS market_name,      
    price_usd,
    'Official TCG' AS listing_title, 
    market_name AS condition         
FROM pokemon_tcg.raw_prices_s3
WHERE market_name LIKE 'tcgplayer%'  
    AND price_usd > 0