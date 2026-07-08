from typing import Optional, Dict, Any, List
from pathlib import Path
import pandas as pd
import requests
import time

from ingestion.base_ingestor import BaseIngestor
from config.logging_config import logger


class ApiIngestor(BaseIngestor):
    def __init__(self, base_url: str, source_path: Optional[Path] = None):
        super().__init__(source_path)
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()

    def read(self, endpoint: str, params: Optional[Dict[str, Any]] = None, paginate: bool = False,
             max_pages: int = 10, timeout_sec: int = 30) -> pd.DataFrame:
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        all_data: List[Dict] = []
        page = 1

        while page <= max_pages:
            if paginate:
                params = {**(params or {}), "page": page, "limit": 100}
            logger.info("API request", extra={"request_url": url, "request_params": str(params)})
            resp = self.session.get(url, params=params, timeout=timeout_sec)
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list):
                all_data.extend(data)
                if not paginate or len(data) < 100:
                    break
            elif isinstance(data, dict):
                all_data.append(data)
                break
            page += 1
            time.sleep(0.5)

        self._data = pd.DataFrame(all_data)
        logger.info("API data loaded", extra={"row_count": len(self._data), "source_url": url})
        return self._data

    def read_multiple(self, endpoints: List[str]) -> Dict[str, pd.DataFrame]:
        return {ep: self.read(ep) for ep in endpoints}
