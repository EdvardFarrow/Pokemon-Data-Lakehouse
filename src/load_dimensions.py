import asyncio
import httpx
import logging
import clickhouse_connect
from config import settings
from schemas import PokemonCardDim

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

TARGET_POKEMONS = ["Abra", "Cubone", "Mimikyu", "Growlithe", "Arcanine", "Charizard"]

async def fetch_card_dimensions(client: httpx.AsyncClient, pokemon_name: str, semaphore: asyncio.Semaphore):
    url = "https://api.pokemontcg.io/v2/cards"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0"}
    if settings.pokemontcg_api_key:
        headers["X-Api-Key"] = settings.pokemontcg_api_key
        
    params = {"q": f'name:"{pokemon_name}"', "pageSize": 10}

    async with semaphore:
        for attempt in range(1, 4):
            try:
                await asyncio.sleep(1.0)
                response = await client.get(url, headers=headers, params=params, timeout=30.0)
                response.raise_for_status()
                
                cards = []
                for item in response.json().get("data", []):
                    card = PokemonCardDim(
                        card_id=item.get("id", "unknown"),
                        name=item.get("name", "unknown"),
                        supertype=item.get("supertype", "Unknown"),
                        subtypes=item.get("subtypes", []),
                        rarity=item.get("rarity", "Unknown"),
                        set_name=item.get("set", {}).get("name", "Unknown"),
                        set_series=item.get("set", {}).get("series", "Unknown"),
                        artist=item.get("artist", "Unknown"),
                        image_url=item.get("images", {}).get("small")
                    )
                    cards.append(card)
                logger.info(f"✅ Downloaded {len(cards)} dimensions for {pokemon_name}")
                return cards
            except Exception as e:
                logger.warning(f"Error {pokemon_name}: {e}. Try {attempt}/3")
        return []

async def main():
    logger.info("Starting collect (Dimensions)...")
    all_cards = []
    semaphore = asyncio.Semaphore(1)
    
    async with httpx.AsyncClient() as client:
        tasks = [fetch_card_dimensions(client, name, semaphore) for name in TARGET_POKEMONS]
        for result in await asyncio.gather(*tasks):
            all_cards.extend(result)

    if not all_cards:
        logger.error("❌ Failed to download data.")
        return

    logger.info("Connecting to ClickHouse to insert a directory...")
    ch_client = clickhouse_connect.get_client(
        host=settings.clickhouse_host, port=settings.clickhouse_port,
        username=settings.clickhouse_user, password=settings.clickhouse_password
    )

    # Preparing data for ClickHouse format (list of lists/tuples)
    data_to_insert = [
        [
            c.card_id, c.name, c.supertype, c.subtypes, c.rarity, 
            c.set_name, c.set_series, c.artist, c.image_url
        ]
        for c in all_cards
    ]
    
    ch_client.insert(f"{settings.clickhouse_db}.dim_pokemon_cards", data_to_insert, 
                    column_names=['card_id', 'name', 'supertype', 'subtypes', 'rarity', 'set_name', 'set_series', 'artist', 'image_url'])
    
    logger.info(f"✅ Directory downloaded! Inserted records: {len(data_to_insert)}")

if __name__ == "__main__":
    asyncio.run(main())