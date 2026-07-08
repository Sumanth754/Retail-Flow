from typing import Optional, Dict
import pandas as pd
from pathlib import Path
from config import settings
from config.logging_config import logger


class FactBuilder:
    def __init__(self, warehouse_path: Optional[Path] = None):
        self.warehouse_path = warehouse_path or settings.warehouse_dir
        self.warehouse_path.mkdir(parents=True, exist_ok=True)

    def _load_dim(self, name: str) -> Optional[pd.DataFrame]:
        path = self.warehouse_path / f"{name}.parquet"
        if path.exists():
            return pd.read_parquet(path)
        logger.warning("Dimension not found", extra={"dimension": name})
        return None

    def build_fact_orders(self, orders_df: pd.DataFrame, customer_sk_map: Dict,
                          product_sk_map: Dict, date_sk_map: Dict) -> pd.DataFrame:
        fact = orders_df.copy()
        fact["order_date_parsed"] = pd.to_datetime(fact["order_date"])
        fact["date_key"] = fact["order_date_parsed"].dt.strftime("%Y-%m-%d")
        fact["customer_sk"] = fact["customer_id"].map(customer_sk_map)
        fact["product_sk"] = fact["product_id"].map(product_sk_map)
        fact["date_sk"] = fact["date_key"].map(date_sk_map)
        fact = fact.dropna(subset=["customer_sk", "product_sk", "date_sk"])
        fact["customer_sk"] = fact["customer_sk"].astype(int)
        fact["product_sk"] = fact["product_sk"].astype(int)
        fact["date_sk"] = fact["date_sk"].astype(int)
        columns = ["order_id", "customer_sk", "product_sk", "date_sk",
                    "quantity", "unit_price", "total_amount", "payment_method",
                    "status", "is_completed", "is_shipped", "is_cancelled"]
        available = [c for c in columns if c in fact.columns]
        fact = fact[available]
        fact = fact.reset_index(drop=True)
        fact.index.name = "order_sk"
        path = self.warehouse_path / "fact_orders.parquet"
        fact.to_parquet(path)
        logger.info("Built fact_orders", extra={"rows": len(fact), "path": str(path)})
        return fact

    def build_agg_daily_sales(self, fact_orders: pd.DataFrame, orders_df: pd.DataFrame) -> pd.DataFrame:
        df = fact_orders.copy()
        if "date_sk" not in df.columns:
            logger.warning("date_sk missing from fact_orders")
            return pd.DataFrame()
        dim_date = self._load_dim("dim_date")
        if dim_date is not None:
            dim_date = dim_date.reset_index()
            df = df.merge(dim_date[["date_sk", "full_date"]], on="date_sk", how="left")
        else:
            df["full_date"] = pd.to_datetime(orders_df["order_date"]).dt.date
        agg = df.groupby("full_date").agg(
            total_orders=("order_id", "nunique"),
            total_revenue=("total_amount", "sum"),
            avg_order_value=("total_amount", "mean"),
            total_units_sold=("quantity", "sum"),
        ).reset_index()
        agg["avg_order_value"] = agg["avg_order_value"].round(2)
        agg["total_revenue"] = agg["total_revenue"].round(2)
        path = self.warehouse_path / "agg_daily_sales.parquet"
        agg.to_parquet(path, index=False)
        logger.info("Built agg_daily_sales", extra={"rows": len(agg), "path": str(path)})
        return agg

    def build_agg_category_performance(self, fact_orders: pd.DataFrame, dim_product: pd.DataFrame) -> pd.DataFrame:
        fact = fact_orders.copy()
        prod = dim_product.copy().reset_index()
        prod = prod[["product_sk", "category", "product_name"]]
        fact = fact.merge(prod, on="product_sk", how="left")
        if "full_date" not in fact.columns:
            dim_date = self._load_dim("dim_date")
            if dim_date is not None:
                dim_date = dim_date.reset_index()
                fact = fact.merge(dim_date[["date_sk", "year", "month"]], on="date_sk", how="left")
            else:
                fact["year"] = 2024
                fact["month"] = 1
        agg = fact.groupby(["category", "year", "month"]).agg(
            total_revenue=("total_amount", "sum"),
            total_orders=("order_id", "nunique"),
        ).reset_index()
        agg["total_revenue"] = agg["total_revenue"].round(2)
        path = self.warehouse_path / "agg_category_performance.parquet"
        agg.to_parquet(path, index=False)
        logger.info("Built agg_category_performance", extra={"rows": len(agg), "path": str(path)})
        return agg
