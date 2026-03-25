import asyncio
import json
import logging
import time
import datetime as dt
from io import BytesIO
from confluent_kafka import Consumer, KafkaError
from minio import Minio
import pyarrow as pa
import pyarrow.parquet as pq
from config import settings


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def get_kafka_consumer() -> Consumer:
    """Initializes a consumer that reads data from the beginning of the topic."""
    conf = {
        'bootstrap.servers': settings.kafka_brokers,
        'group.id': 'lakehouse_ingester_group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False 
    }
    return Consumer(conf)

def get_minio_client() -> Minio:
    """Connects to Data Lake."""
    endpoint = settings.minio_endpoint.replace("http://", "").replace("https://", "")
    return Minio(
        endpoint=endpoint,
        access_key=settings.minio_root_user,
        secret_key=settings.minio_root_password,
        secure=False
    )


def upload_batch_to_minio(minio_client: Minio, messages: list):
    """
    Converts a list of JSON messages to Parquet and uploads to MinIO,
    partitioning them by year/month/day folders.
    """
    if not messages:
        return

    # Extract raw dictionaries from Kafka messages
    data = []
    for msg in messages:
        try:
            val = msg.value().decode('utf-8')
            data.append(json.loads(val))
        except Exception as e:
            logger.error(f"Message decoding error: {e}")
            continue

    if not data:
        return

    # Create a PyArrow table from dictionaries
    table = pa.Table.from_pylist(data)

    # Partitioning in the Data Lake
    # Use the current date for the folder structure
    now = dt.datetime.now(dt.timezone.utc)
    file_name = f"prices_{now.strftime('%H%M%S')}.parquet"
    object_name = f"raw/prices/year={now.year}/month={now.month:02d}/day={now.day:02d}/{file_name}"

    # Write the table to Parquet in memory
    buf = BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    
    # Send the buffer to MinIO
    length = buf.getbuffer().nbytes
    minio_client.put_object(
        bucket_name=settings.minio_bucket_raw,
        object_name=object_name,
        data=buf,
        length=length,
        content_type="application/octet-stream"
    )
    
    logger.info(f"✅ Saved a batch of {len(data)} records to s3://{settings.minio_bucket_raw}/{object_name}")


async def consume_and_store():
    consumer = get_kafka_consumer()
    minio_client = get_minio_client()
    
    consumer.subscribe([settings.kafka_topic_prices])
    logger.info("Worker started. Listening to the topic...")

    batch = []
    batch_size = 50 
    flush_interval = 10 
    last_flush_time = time.time()
    
    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg is not None and not msg.error():
                batch.append(msg)
            elif msg is not None and msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka error: {msg.error()}")

            current_time = time.time()
            time_elapsed = current_time - last_flush_time
            
            if len(batch) > 0 and (len(batch) >= batch_size or time_elapsed >= flush_interval):
                logger.info(f"Drop batch: {len(batch)} messages ({int(time_elapsed)} sec).")
                upload_batch_to_minio(minio_client, batch)
                consumer.commit()
                batch.clear()
                last_flush_time = current_time

    except KeyboardInterrupt:
        logger.info("Shutting down the worker...")
    finally:
        if batch:
            logger.info(f"Writing the remaining {len(batch)} messages...")
            upload_batch_to_minio(minio_client, batch)
            consumer.commit()
            
        consumer.close()

if __name__ == "__main__":
    asyncio.run(consume_and_store())