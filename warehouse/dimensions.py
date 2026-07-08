from typing import Optional
import pandas as pd
from pathlib import Path
from config import settings
from config.logging_config import logger


class DimensionBuilder:
    def __init__(self, warehouse_path: Optional[Path] = None):
        self.warehouse_path = warehouse_path or settings.warehouse_dir
        self.warehouse_path.mkdir(parents=True, exist_ok=True)

    def build_dim_customer(self, customers_df: pd.DataFrame) -> pd.DataFrame:
        dim = customers_df[["customer_id", "full_name", "email", "city", "signup_date"]].copy()
        dim["signup_date"] = pd.to_datetime(dim["signup_date"])
        dim["signup_year"] = dim["signup_date"].dt.year
        dim["signup_month"] = dim["signup_date"].dt.month
        dim["effective_date"] = pd.Timestamp.now()
        dim["is_current"] = True
        dim = dim.reset_index(drop=True)
        dim.index.name = "customer_sk"
        path = self.warehouse_path / "dim_customer.parquet"
        dim.to_parquet(path)
        logger.info("Built dim_customer", extra={"rows": len(dim), "path": str(path)})
        return dim

    def build_dim_product(self, products_df: pd.DataFrame) -> pd.DataFrame:
        dim = products_df[["product_id", "product_name", "category", "price", "stock_quantity", "supplier"]].copy()
        dim["price_category"] = pd.cut(dim["price"], bins=[0, 25, 100, 500, float("inf")],
                                       labels=["Budget", "Mid-Range", "Premium", "Luxury"])
        dim["is_low_stock"] = (dim["stock_quantity"] < 10).astype(int)
        dim = dim.reset_index(drop=True)
        dim.index.name = "product_sk"
        path = self.warehouse_path / "dim_product.parquet"
        dim.to_parquet(path)
        logger.info("Built dim_product", extra={"rows": len(dim), "path": str(path)})
        return dim

    def build_dim_date(self, start_date: str = "2023-01-01", end_date: str = "2025-12-31") -> pd.DataFrame:
        dates = pd.date_range(start=start_date, end=end_date, freq="D")
        dim = pd.DataFrame({"full_date": dates})
        dim["year"] = dim["full_date"].dt.year
        dim["quarter"] = dim["full_date"].dt.quarter
        dim["month"] = dim["full_date"].dt.month
        dim["month_name"] = dim["full_date"].dt.month_name()
        dim["day"] = dim["full_date"].dt.day
        dim["day_of_week"] = dim["full_date"].dt.dayofweek
        dim["day_name"] = dim["full_date"].dt.day_name()
        dim["is_weekend"] = dim["day_of_week"].isin([5, 6])
        dim = dim.reset_index(drop=True)
        dim.index.name = "date_sk"
        path = self.warehouse_path / "dim_date.parquet"
        dim.to_parquet(path)
        logger.info("Built dim_date", extra={"rows": len(dim), "path": str(path)})
        return dim

    def build_dim_location(self, customers_df: pd.DataFrame) -> pd.DataFrame:
        dim = customers_df[["city"]].drop_duplicates().reset_index(drop=True)
        dim["state"] = "Unknown"
        dim["region"] = "Unknown"
        dim["country"] = "USA"
        dim = dim.reset_index(drop=True)
        dim.index.name = "location_sk"
        path = self.warehouse_path / "dim_location.parquet"
        dim.to_parquet(path)
        logger.info("Built dim_location", extra={"rows": len(dim), "path": str(path)})
        return dim
