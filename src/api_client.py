import asyncio
import httpx
import logging
import json
from decimal import Decimal
from typing import List, Tuple
from confluent_kafka import Producer
from config import settings
from schemas import PokemonCardDim, CardPriceEvent


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

TARGET_POKEMONS = ["Abra", "Charizard", "Cubone", "Mimikyu", "Growlithe", "Arcanine"]

# Kafka
def delivery_report(err, msg):
    """
    Callback triggered by the broker upon successful or failed delivery.
    """
    if err is not None:
        logger.error(f"❌ Delivery error to Redpanda: {err}")
    else:
        logger.debug(f"✅ Sent to {msg.topic()} [Partition: {msg.partition()}]")

def get_kafka_producer() -> Producer:
    """Initializes the Kafka producer."""
    conf = {
        'bootstrap.servers': settings.kafka_brokers,
        'client.id': 'pokemon_price_scraper',
        'acks': 'all' 
    }
    return Producer(conf)

# API Parser

async def fetch_cards_for_pokemon(
    client: httpx.AsyncClient, pokemon_name: str, semaphore: asyncio.Semaphore
) -> Tuple[List[PokemonCardDim], List[CardPriceEvent]]:
    
    url = "https://api.pokemontcg.io/v2/cards"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0",
        "Accept": "application/json"
    }
    if settings.pokemontcg_api_key:
        headers["X-Api-Key"] = settings.pokemontcg_api_key
        
    params = {"q": f'name:"{pokemon_name}"', "pageSize": 10}

    async with semaphore:
        for attempt in range(1, 4):
            try:
                await asyncio.sleep(1.0)
                response = await client.get(url, headers=headers, params=params, timeout=30.0)
                response.raise_for_status() 
                
                data = response.json().get("data", [])
                cards = []
                prices = []
                
                for item in data:
                    card_id = item.get("id", "unknown")
                    
                    # Dimensions
                    try:
                        card = PokemonCardDim(
                            card_id=card_id,
                            name=item.get("name", "unknown"),
                            set_name=item.get("set", {}).get("name", "Unknown Set"),
                            rarity=item.get("rarity", "Unknown"),
                            image_url=item.get("images", {}).get("small")
                        )
                        cards.append(card)
                    except Exception as ve:
                        logger.error(f"❌ Error parsing card {card_id}: {ve}")

                    # Facts (Prices)
                    tcgplayer = item.get("tcgplayer", {})
                    market_prices = tcgplayer.get("prices", {})
                    
                    if market_prices:
                        for price_type, details in market_prices.items():
                            market_price = details.get("market") or details.get("mid")
                            if market_price:
                                price_event = CardPriceEvent(
                                    card_id=card_id,
                                    market_name=f"tcgplayer_{price_type}",
                                    price_usd=Decimal(str(market_price))
                                )
                                prices.append(price_event)
                
                logger.info(f"✅ [{pokemon_name}] Downloaded {len(cards)} cards, found {len(prices)} prices.")
                return cards, prices 

            except httpx.HTTPStatusError as e:
                if e.response.status_code == 429:
                    logger.warning(f"⚠️ [{pokemon_name}] Rate limit. Waiting...")
                    await asyncio.sleep(5.0)
                else:
                    logger.error(f"❌ HTTP Error {e.response.status_code}")
                    break
            except httpx.RequestError as e:
                logger.warning(f"🔌 [{pokemon_name}] Network failure. Retry {attempt}/3...")
        
        return [], [] 

async def main():
    logger.info("Initializing Redpanda Producer...")
    producer = get_kafka_producer()
    
    logger.info("Starting data collection...")
    all_cards = []
    
    semaphore = asyncio.Semaphore(1)
    async with httpx.AsyncClient() as client:
        tasks = [fetch_cards_for_pokemon(client, name, semaphore) for name in TARGET_POKEMONS]
        results = await asyncio.gather(*tasks)
        
        for cards, prices in results:
            all_cards.extend(cards)
            
            # STREAMING TO REDPANDA
            for price_event in prices:
                producer.produce(
                    topic=settings.kafka_topic_prices,
                    key=price_event.card_id.encode('utf-8'), 
                    value=price_event.model_dump_json().encode('utf-8'),
                    callback=delivery_report
                )
                producer.poll(0)

    logger.info("Waiting for remaining messages to be sent to the broker (flush)...")
    producer.flush()
    
    logger.info(f"✅ Streaming completed. Prices sent: {sum(len(p) for _, p in results)}")

if __name__ == "__main__":
    asyncio.run(main())