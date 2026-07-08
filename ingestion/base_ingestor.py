from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional
import pandas as pd

from config import settings
from config.logging_config import logger


class BaseIngestor(ABC):
    def __init__(self, source_path: Optional[Path] = None):
        self.source_path = source_path or settings.raw_dir
        self.source_path.mkdir(parents=True, exist_ok=True)
        self._data: Optional[pd.DataFrame] = None

    @abstractmethod
    def read(self, *args, **kwargs) -> pd.DataFrame:
        pass

    @property
    def data(self) -> Optional[pd.DataFrame]:
        return self._data

    def preview(self, n: int = 5) -> pd.DataFrame:
        if self._data is None:
            raise ValueError("No data loaded. Call read() first.")
        return self._data.head(n)

    def to_staging(self, filename: str, staging_dir: Optional[Path] = None) -> Path:
        if self._data is None:
            raise ValueError("No data loaded. Call read() first.")
        dest = (staging_dir or settings.staging_dir) / filename
        dest.parent.mkdir(parents=True, exist_ok=True)
        self._data.to_parquet(dest, index=False)
        logger.info("Data written to staging", extra={"dest_path": str(dest), "row_count": len(self._data)})
        return dest
