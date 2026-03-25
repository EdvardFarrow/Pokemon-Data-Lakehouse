from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional, List
from pydantic import BaseModel, Field


class PokemonCardDim(BaseModel):
    card_id: str
    name: str
    supertype: Optional[str] = "Unknown"
    subtypes: List[str] = Field(default_factory=list) # Lists (Basic, EX)
    rarity: Optional[str] = "Unknown"
    set_name: str = "Unknown"
    set_series: str = "Unknown"
    artist: Optional[str] = "Unknown"
    image_url: Optional[str] = None



class CardPriceEvent(BaseModel):
    """Fact: An event of price change in the market"""
    card_id: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    market_name: str
    price_usd: Decimal
    
    listing_title: Optional[str] = None
    condition: Optional[str] = None
    
    class Config:
        json_encoders = {
            Decimal: lambda v: str(v)
        }