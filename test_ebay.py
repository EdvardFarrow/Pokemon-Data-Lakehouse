import asyncio
import httpx
import base64
import logging
from src.config import settings


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


async def get_ebay_token(client: httpx.AsyncClient) -> str:
    """Obtain an OAuth token for authorization"""
    logger.info("Trying to get a eBay token...")
    
    if not settings.ebay_client_id or not settings.ebay_client_secret:
        raise ValueError("❌ eBay keys not found in .env file!")
        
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
    
    token = response.json().get("access_token")
    logger.info("✅ Token successfully received!")
    return token

async def search_pokemon_cards(client: httpx.AsyncClient, token: str, query: str):
    """Looking for lots at auction"""
    logger.info(f"Searching for lots: '{query}'...")
    
    url = "https://api.ebay.com/buy/browse/v1/item_summary/search"
    headers = {
        "Authorization": f"Bearer {token}",
        "X-EBAY-C-MARKETPLACE-ID": "EBAY_US" 
    }
    
    params = {
        "q": query,
        "category_ids": "2536", 
        "limit": 5 
    }
    
    response = await client.get(url, headers=headers, params=params)
    response.raise_for_status()
    
    items = response.json().get("itemSummaries", [])
    logger.info(f"✅ Found {len(items)} lots:\n")
    
    for item in items:
        item_id = item.get("itemId")
        title = item.get("title")
        price = item.get("price", {}).get("value")
        currency = item.get("price", {}).get("currency")
        condition = item.get("condition", "Unknown")
        
        print(f"ID: {item_id}")
        print(f"Title: {title}")
        print(f"Price: {price} {currency}")
        print(f"Condition: {condition}")
        print("-" * 50)

async def main():
    async with httpx.AsyncClient() as client:
        try:
            token = await get_ebay_token(client)
            await search_pokemon_cards(client, token, "Charizard Holo Base Set")
        except httpx.HTTPStatusError as e:
            logger.error(f"❌ API Error: {e.response.status_code} - {e.response.text}")
        except Exception as e:
            logger.error(f"❌ System Error: {e}")

if __name__ == "__main__":
    import sys
    import os
    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    
    asyncio.run(main())