import json
from datetime import datetime, timezone
from confluent_kafka import Producer

producer = Producer({'bootstrap.servers': 'localhost:19092'})

fake_event = {
    "card_id": "base1-4", 
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "market_name": "test_market",
    "price_usd": 999.99
}

producer.produce('pokemon_prices_raw', value=json.dumps(fake_event).encode('utf-8'))
producer.flush()
print("✅ Fake price Charizard send to Redpanda!")