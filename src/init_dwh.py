import logging
import clickhouse_connect
from config import settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def init_clickhouse():
    logger.info("Connecting to ClickHouse...")
    client = clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password
    )

    client.command(f"CREATE DATABASE IF NOT EXISTS {settings.clickhouse_db}")

    # Dimension table
    logger.info("Create dimension table (dim_pokemon_cards)...")
    client.command(f"""
    CREATE TABLE IF NOT EXISTS {settings.clickhouse_db}.dim_pokemon_cards
    (
        card_id String,
        name String,
        supertype String,
        subtypes Array(String),
        rarity String,
        set_name String,
        set_series String,
        artist String,
        image_url String
    ) ENGINE = ReplacingMergeTree()
    ORDER BY card_id
    """)

    # Raw Fact table
    logger.info("Create raw table (raw_prices_s3)...")
    s3_url = f"http://minio:9000/{settings.minio_bucket_raw}/raw/prices/*/*/*/*.parquet"
    client.command(f"DROP TABLE IF EXISTS {settings.clickhouse_db}.raw_prices_s3")
    client.command(f"""
    CREATE TABLE {settings.clickhouse_db}.raw_prices_s3
    (
        card_id String,
        timestamp String,
        market_name String,
        price_usd Float64
    ) ENGINE = S3('{s3_url}', '{settings.minio_root_user}', '{settings.minio_root_password}', 'Parquet')
    """)
    
    logger.info("✅ SUCCESS.")

if __name__ == "__main__":
    init_clickhouse()