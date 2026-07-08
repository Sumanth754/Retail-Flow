from typing import List, Optional, Dict, Any
import pandas as pd
import numpy as np
from config.logging_config import logger


class DataCleaner:
    def __init__(self, df: pd.DataFrame):
        self.df = df.copy()
        self.cleaning_log: List[Dict[str, Any]] = []

    def drop_duplicates(self, subset: Optional[List[str]] = None, keep: str = "first") -> "DataCleaner":
        before = len(self.df)
        self.df = self.df.drop_duplicates(subset=subset, keep=keep)
        removed = before - len(self.df)
        if removed:
            self.cleaning_log.append({"action": "drop_duplicates", "removed": removed})
            logger.info("Dropped duplicates", extra={"removed": removed})
        return self

    def fill_missing(self, column: str, method: str = "value", value: Any = None) -> "DataCleaner":
        before = self.df[column].isnull().sum()
        if before == 0:
            return self
        if method == "value":
            self.df[column] = self.df[column].fillna(value)
        elif method == "mean":
            self.df[column] = self.df[column].fillna(self.df[column].mean())
        elif method == "median":
            self.df[column] = self.df[column].fillna(self.df[column].median())
        elif method == "mode":
            self.df[column] = self.df[column].fillna(self.df[column].mode().iloc[0] if not self.df[column].mode().empty else None)
        elif method == "ffill":
            self.df[column] = self.df[column].ffill()
        elif method == "bfill":
            self.df[column] = self.df[column].bfill()
        self.cleaning_log.append({"action": "fill_missing", "column": column, "method": method, "filled": before})
        logger.info("Filled missing values", extra={"column": column, "method": method, "filled": before})
        return self

    def drop_missing(self, column: str) -> "DataCleaner":
        before = len(self.df)
        self.df = self.df.dropna(subset=[column])
        removed = before - len(self.df)
        if removed:
            self.cleaning_log.append({"action": "drop_missing", "column": column, "removed": removed})
            logger.info("Dropped rows with missing values", extra={"column": column, "removed": removed})
        return self

    def remove_outliers_iqr(self, column: str, multiplier: float = 1.5) -> "DataCleaner":
        Q1 = self.df[column].quantile(0.25)
        Q3 = self.df[column].quantile(0.75)
        IQR = Q3 - Q1
        lower = Q1 - multiplier * IQR
        upper = Q3 + multiplier * IQR
        before = len(self.df)
        self.df = self.df[(self.df[column] >= lower) & (self.df[column] <= upper)]
        removed = before - len(self.df)
        if removed:
            self.cleaning_log.append({"action": "remove_outliers", "column": column, "removed": removed, "lower": lower, "upper": upper})
            logger.info("Removed outliers", extra={"column": column, "removed": removed, "lower": lower, "upper": upper})
        return self

    def standardize_date(self, column: str, fmt: str = "%Y-%m-%d") -> "DataCleaner":
        original_dtype = self.df[column].dtype
        if not np.issubdtype(original_dtype, np.datetime64):
            self.df[column] = pd.to_datetime(self.df[column], errors="coerce")
        self.cleaning_log.append({"action": "standardize_date", "column": column})
        return self

    def strip_whitespace(self, columns: Optional[List[str]] = None) -> "DataCleaner":
        target_cols = columns or self.df.select_dtypes(include="object").columns.tolist()
        for col in target_cols:
            if col in self.df.columns:
                self.df[col] = self.df[col].astype(str).str.strip()
        self.cleaning_log.append({"action": "strip_whitespace", "columns": target_cols})
        return self

    def rename_columns(self, mapping: Dict[str, str]) -> "DataCleaner":
        self.df = self.df.rename(columns=mapping)
        self.cleaning_log.append({"action": "rename_columns", "mapping": mapping})
        return self

    def cast_dtype(self, column: str, dtype: str) -> "DataCleaner":
        try:
            self.df[column] = self.df[column].astype(dtype)
            self.cleaning_log.append({"action": "cast_dtype", "column": column, "dtype": dtype})
        except Exception as e:
            logger.warning("Cast failed", extra={"column": column, "dtype": dtype, "error": str(e)})
        return self

    def get_report(self) -> Dict[str, Any]:
        return {
            "original_shape": self.cleaning_log[0].get("original_shape") if self.cleaning_log else None,
            "final_shape": list(self.df.shape),
            "operations": self.cleaning_log,
        }
