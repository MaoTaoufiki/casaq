from dagster import Definitions, load_assets_from_modules
from .assets import fetch_assets, silver_assets
from .assets.gold import dimensions, price_facts, analytics

defs = Definitions(
    assets=[
        *load_assets_from_modules([fetch_assets]),
        *load_assets_from_modules([silver_assets]),
        *load_assets_from_modules([dimensions]),
        *load_assets_from_modules([price_facts]),
        *load_assets_from_modules([analytics]),
    ]
)
