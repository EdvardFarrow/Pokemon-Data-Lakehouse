
# Pokémon TCG Lakeside Data

Infrastructure for collecting and analyzing market prices for Pokémon trading cards for the first time. The project handles streaming data and batch processing within a shared storage environment.

## Key Features

- **Hybrid implementation:** Combining API downloads (TCGPlayer) and live auction streaming (eBay).

- **Medallion architecture:** Three-tier data processing (Bronze -> Silver -> Gold).

- **Real-time analytics:** Preview of the market spread between retail and auctions.

- **Automatic quality:** Data cleansing from "garbage" (repacks, empty boxes, counterfeits) at the SQL model level.

## Tech Stack

- **Language:** Python 3.12 (Asyncio, HTTPX)

- **Orchestration:** Apache Airflow

- **Message Broker:** Redpanda (Kafka API)

- **Storage (Object Storage):** MinIO (S3-compatible)

- **DBMS/Warehouse:** ClickHouse

- **Transformations:** dbt (data construction tool)

- **Monitoring:** Grafana and Telegram Bot API

- **Infrastructure:** Docker and Docker Compose.

## Data Architecture

1. **Bronze (Raw):** Data from Kafka is defined by the `lake_ingester.py` worker in MinIO in the **Parquet** format. ClickHouse supports it via the **S3 Engine`.

2. Silver (Intermediate): Data is typified using dbt. MultiSearchAnyCaseInsensitivity is used to filter invalid eBay listings by keywords.

3. Gold (Marts): The final storefront selects all marketplaces using UNION ALL and matches them with a single directory map (Entity Solution).
