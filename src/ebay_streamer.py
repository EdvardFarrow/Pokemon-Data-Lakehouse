import asyncio
import httpx
import base64
import logging
import json
from decimal import Decimal
from confluent_kafka import Producer
from config import settings
from schemas import CardPriceEvent


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


TARGET_POKEMONS = ["Abra", "Charizard", "Cubone", "Mimikyu", "Growlithe", "Arcanine"]

def get_kafka_producer() -> Producer:
    conf = {
        'bootstrap.servers': settings.kafka_brokers,
        'client.id': 'ebay_price_streamer',
        'acks': 'all'
    }
    return Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        logger.error(f"❌ Delivery Error Redpanda: {err}")

async def get_ebay_token(client: httpx.AsyncClient) -> str:
    credentials = f"{settings.ebay_client_id}:{settings.ebay_client_secret}"
    encoded_credentials = base64.b64encode(credentials.encode()).decode()
    
    url = "https://api.ebay.com/identity/v1/oauth2/token"
    headers = {
        "Authorization": f"Basic {encoded_credentials}",
        "Content-Type": "application/x-www-form-urlencoded"
    }
    data = {
        "grant_type": "client_credentials",
        "scope": "https://api.ebay.com/oauth/api_scope"
    }
    
    response = await client.post(url, headers=headers, data=data)
    response.raise_for_status()
    return response.json().get("access_token")

async def fetch_and_produce_ebay(client: httpx.AsyncClient, token: str, pokemon: str, producer: Producer):
    url = "https://api.ebay.com/buy/browse/v1/item_summary/search"
    headers = {
        "Authorization": f"Bearer {token}",
        "X-EBAY-C-MARKETPLACE-ID": "EBAY_US"
    }
    params = {
        "q": f"{pokemon} pokemon card",
        "category_ids": "2536", 
        "limit": 10 
    }
    
    try:
        response = await client.get(url, headers=headers, params=params)
        response.raise_for_status()
        items = response.json().get("itemSummaries", [])
        
        events_sent = 0
        for item in items:
            price_val = item.get("price", {}).get("value")
            if not price_val:
                continue
                
            event = CardPriceEvent(
                card_id=item.get("itemId", "unknown_ebay_id"),
                market_name="ebay",
                price_usd=Decimal(str(price_val)),
                listing_title=item.get("title", "No Title"),
                condition=item.get("condition", "Unknown")
            )
            
            producer.produce(
                topic=settings.kafka_topic_prices,
                key=pokemon.encode('utf-8'), 
                value=event.model_dump_json().encode('utf-8'),
                callback=delivery_report
            )
            events_sent += 1
            
        producer.poll(0)
        logger.info(f"✅ [{pokemon}] Send {events_sent} lots from eBay to Redpanda.")
        
    except Exception as e:
        logger.error(f"❌ Parsing error {pokemon}: {e}")

async def main():
    producer = get_kafka_producer()
    logger.info("Start eBay Streamer...")
    
    async with httpx.AsyncClient() as client:
        while True: 
            try:
                logger.info("Get a fresh eBay token...")
                token = await get_ebay_token(client)
                
                for pokemon in TARGET_POKEMONS:
                    await fetch_and_produce_ebay(client, token, pokemon, producer)
                    await asyncio.sleep(2) 
                
                producer.flush()
                logger.info("The cycle is complete. Waiting for 60 seconds before the next request....\n")
                await asyncio.sleep(60)
                
            except Exception as e:
                logger.error(f"Critical error in main loop: {e}")
                await asyncio.sleep(10)

if __name__ == "__main__":
    asyncio.run(main())