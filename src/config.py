from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    # MinIO
    minio_endpoint: str = "localhost:9002"
    minio_root_user: str
    minio_root_password: str
    minio_bucket_raw: str = "pokemon-raw-data"

    # Redpanda
    kafka_brokers: str
    kafka_topic_prices: str = "pokemon_prices_raw"
    
    # ClickHouse
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    clickhouse_db: str = "pokemon_tcg"

    # APIs
    pokemontcg_api_key: str = ""
    ebay_client_id: str = ""
    ebay_client_secret: str = ""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


settings = Settings()