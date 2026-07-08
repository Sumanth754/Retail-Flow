from pathlib import Path
from typing import Dict, Optional
import pandas as pd

from ingestion import CsvIngestor, JsonIngestor, ApiIngestor
from config import settings
from config.logging_config import logger


class IngestionOrchestrator:
    def __init__(self):
        self.csv = CsvIngestor(settings.sample_dir)
        self.json = JsonIngestor(settings.sample_dir)
        self.api = ApiIngestor(settings.retail_api_base_url)
        self.results: Dict[str, pd.DataFrame] = {}

    def ingest_all(self, copy_to_raw: bool = True) -> Dict[str, pd.DataFrame]:
        logger.info("Starting ingestion pipeline")

        self.results["customers"] = self.csv.read("customers.csv")
        self.results["orders"] = self.csv.read("orders.csv")
        self.results["products"] = self.json.read("products.json")
        self.results["reviews"] = self.json.read("reviews.json")

        try:
            self.results["api_products"] = self.api.read("products", timeout_sec=10)
            logger.info("Fetched API products")
        except Exception as e:
            logger.warning("API unavailable (offline mode)", extra={"reason": str(e)[:50]})

        if copy_to_raw:
            self._copy_to_raw()

        logger.info("Ingestion complete", extra={"datasets": list(self.results.keys())})
        return self.results

    def _copy_to_raw(self):
        raw_dir = settings.raw_dir
        raw_dir.mkdir(parents=True, exist_ok=True)
        for name, df in self.results.items():
            path = raw_dir / f"{name}.parquet"
            df.to_parquet(path, index=False)
            logger.info("Copied to raw", extra={"dataset": name, "path": str(path)})

    def get_summary(self) -> Dict[str, int]:
        return {name: len(df) for name, df in self.results.items()}
