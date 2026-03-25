{{ config(
    materialized='view' 
) }}

WITH raw_ebay AS (
    SELECT
        card_id,
        parseDateTimeBestEffort(timestamp) AS price_timestamp,
        market_name,
        price_usd,
        listing_title,
        condition
    FROM pokemon_tcg.raw_prices_s3
    WHERE market_name = 'ebay'
)

SELECT 
    *
FROM raw_ebay
WHERE 
    multiSearchAnyCaseInsensitive(listing_title, [
        'pack',         -- Boosters and repacks
        'proxy',        -- Counterfeits for the game
        'custom',       -- Homemade art
        'art',          -- Just drawings
        'digital',      -- Digital versions for online play
        'empty',        -- Empty boxes
        'wrapper',      -- Booster wrappers
        'box',          -- Whole boxes
        'psa',          -- (Optional) Remove graded cards, as they break the average price of a raw card
        'cgc',          -- Also a grading company
        'bgs'           -- And another one
        ]) = 0
    
    AND listing_title IS NOT NULL
    AND price_usd > 0