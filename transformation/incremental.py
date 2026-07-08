from typing import Optional, Dict, Any
from pathlib import Path
import json
import pandas as pd
from datetime import datetime
from config import settings
from config.logging_config import logger


class IncrementalLoader:
    def __init__(self, watermark_file: str = "watermark.json"):
        self.watermark_file = Path(settings.project_root) / watermark_file
        self.watermarks: Dict[str, str] = self._load_watermarks()

    def _load_watermarks(self) -> Dict[str, str]:
        if self.watermark_file.exists():
            with open(self.watermark_file) as f:
                return json.load(f)
        return {}

    def _save_watermarks(self):
        with open(self.watermark_file, "w") as f:
            json.dump(self.watermarks, f, indent=2)

    def get_watermark(self, dataset: str) -> Optional[str]:
        return self.watermarks.get(dataset)

    def set_watermark(self, dataset: str, timestamp: str):
        self.watermarks[dataset] = timestamp
        self._save_watermarks()
        logger.info("Watermark updated", extra={"dataset": dataset, "timestamp": timestamp})

    def filter_new_rows(self, df: pd.DataFrame, date_column: str, dataset: str) -> pd.DataFrame:
        watermark = self.get_watermark(dataset)
        if watermark is None:
            logger.info("No watermark, processing full dataset", extra={"dataset": dataset})
            return df
        df[date_column] = pd.to_datetime(df[date_column])
        filtered = df[df[date_column] > pd.Timestamp(watermark)]
        logger.info("Incremental filter applied", extra={"dataset": dataset, "new_rows": len(filtered), "watermark": watermark})
        return filtered

    def update_watermark_from_df(self, df: pd.DataFrame, date_column: str, dataset: str):
        if not df.empty:
            latest = df[date_column].max()
            if isinstance(latest, pd.Timestamp):
                latest = latest.strftime("%Y-%m-%d %H:%M:%S")
            self.set_watermark(dataset, str(latest))
