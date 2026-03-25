{{ config(materialized='view') }}

WITH ebay_clean AS (
    SELECT 
        card_id,
        price_timestamp,
        market_name,
        price_usd,
        listing_title,
        condition
    FROM {{ ref('stg_ebay_clean_prices') }}
),

tcg_clean AS (
    SELECT 
        card_id,
        price_timestamp,
        market_name,
        price_usd,
        listing_title,
        condition
    FROM {{ ref('stg_tcgplayer_prices') }}
)

SELECT * FROM ebay_clean
UNION ALL
SELECT * FROM tcg_clean