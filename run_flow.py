import sys

from src.config import (
    DEAO_SCRAPING_MODE,
    SCRAPING_MODE,
    SCRAPING_MONTH,
    SCRAPING_TARGET,
    SCRAPING_YEAR,
)
from src.flows.deao_processing import deao_processing
from src.flows.decp_processing import decp_processing
from src.flows.get_cog import get_cog
from src.flows.scrap_appels_doffres_closed import scrap_appels_doffres_closed
from src.flows.scrap_appels_doffres_open import scrap_appels_doffres_open
from src.flows.scrap_attributions import scrap_attributions
from src.flows.sirene_preprocess import sirene_preprocess
from src.tasks.bucket_sync import (
    download_resource_cache,
    download_sirene_data,
    upload_resource_cache,
    upload_sirene_data,
)

FUNCTIONS = {
    "sirene_preprocess": sirene_preprocess,
    "decp_processing": decp_processing,
    "deao_processing": deao_processing,
    "scrap_appels_doffres_open": scrap_appels_doffres_open,
    "scrap_appels_doffres_closed": scrap_appels_doffres_closed,
    "get_cog": get_cog,
    "scrap_attributions": scrap_attributions,
    "upload_resource_cache": upload_resource_cache,
    "download_resource_cache": download_resource_cache,
    "upload_sirene_data": upload_sirene_data,
    "download_sirene_data": download_sirene_data,
}

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python flows.py <function_name>")
        print("Available functions:", list(FUNCTIONS.keys()))
        sys.exit(1)

    func_name = sys.argv[1]
    if func_name not in FUNCTIONS:
        print(f"Unknown function: {func_name}")
        print("Available functions:", list(FUNCTIONS.keys()))
        sys.exit(1)

    # Call the function
    if func_name == "scrap_attributions":
        scrap_attributions(
            mode=SCRAPING_MODE,
            target=SCRAPING_TARGET,
            month=SCRAPING_MONTH,
            year=SCRAPING_YEAR,
        )
    elif func_name == "scrap_appels_doffres_closed":
        scrap_appels_doffres_closed(mode=DEAO_SCRAPING_MODE)
    else:
        FUNCTIONS[func_name]()
