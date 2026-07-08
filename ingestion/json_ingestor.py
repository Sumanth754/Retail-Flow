from pathlib import Path
from typing import Optional
import pandas as pd

from ingestion.base_ingestor import BaseIngestor
from config.logging_config import logger


class JsonIngestor(BaseIngestor):
    def __init__(self, source_path: Optional[Path] = None):
        super().__init__(source_path)

    def read(self, file_path: str, orient: str = "records", **kwargs) -> pd.DataFrame:
        full_path = Path(file_path) if Path(file_path).is_absolute() else self.source_path / file_path
        logger.info("Reading JSON", extra={"file_path": str(full_path)})
        self._data = pd.read_json(full_path, orient=orient, **kwargs)
        logger.info("JSON loaded", extra={"row_count": len(self._data), "col_list": list(self._data.columns)})
        return self._data
