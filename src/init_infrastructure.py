import logging
from config import settings
from minio import Minio
from minio.error import S3Error
from confluent_kafka.admin import AdminClient, NewTopic


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def init_minio():
    """Creates a raw bucket in the Data Lake if it does not exist"""
    logger.info("Connecting to MinIO...")
    
    endpoint = settings.minio_endpoint.replace("http://", "").replace("https://", "")
    
    client = Minio(
        endpoint=endpoint,
        access_key=settings.minio_root_user,
        secret_key=settings.minio_root_password,
        secure=False
    )
    
    try:
        if not client.bucket_exists(settings.minio_bucket_raw):
            client.make_bucket(settings.minio_bucket_raw)
            logger.info(f"✅ Bucket '{settings.minio_bucket_raw}' successfully created.")
        else:
            logger.info(f"⚡ Bucket '{settings.minio_bucket_raw}' already exist.")
    except S3Error as e:
        logger.error(f"❌ MinIO Error: {e}")

def init_redpanda():
    """Creates a topic in Redpanda if it doesn't exist."""
    logger.info("Connecting to Redpanda...")
    
    admin_client = AdminClient({'bootstrap.servers': settings.kafka_brokers})
    metadata = admin_client.list_topics(timeout=10)
    
    if settings.kafka_topic_prices not in metadata.topics:
        new_topic = NewTopic(
            topic=settings.kafka_topic_prices,
            num_partitions=3,
            replication_factor=1
        )
        
        futures = admin_client.create_topics([new_topic])
        for topic, future in futures.items():
            try:
                future.result()
                logger.info(f"✅ Topic '{topic}' (partitions: 3) successfuly created.")
            except Exception as e:
                logger.error(f"❌ Failed to create topic '{topic}': {e}")
    else:
        logger.info(f"⚡ Topic '{settings.kafka_topic_prices}' already exist.")

if __name__ == "__main__":
    logger.info("=== Starting infrastructure initialization ===")
    init_minio()
    init_redpanda()
    logger.info("=== Initialization complete ===")