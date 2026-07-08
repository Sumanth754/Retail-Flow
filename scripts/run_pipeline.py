"""
RetailFlow Full Pipeline Runner

Executes the complete ETL pipeline:
1. Generate sample data (if not exists)
2. Ingest CSV, JSON, and API data
3. Validate and clean
4. Build Star Schema warehouse
5. Generate analytics aggregates
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.logging_config import logger
from ingestion import CsvIngestor, JsonIngestor
from validation.validator import DataValidator
from validation.cleaning import DataCleaner
from warehouse.dimensions import DimensionBuilder
from warehouse.facts import FactBuilder
from config import settings


def ensure_sample_data():
    sample_dir = settings.sample_dir
    if not list(sample_dir.glob("*.csv")) and not list(sample_dir.glob("*.json")):
        logger.info("Sample data not found, generating...")
        from scripts.generate_sample_data import main as gen
        gen()
    else:
        logger.info("Sample data exists")


def main():
    logger.info("=" * 60)
    logger.info("RetailFlow Pipeline Starting")
    logger.info("=" * 60)

    ensure_sample_data()

    sample_dir = settings.sample_dir
    csv = CsvIngestor(sample_dir)
    json_ing = JsonIngestor(sample_dir)

    customers = csv.read("customers.csv")
    orders = csv.read("orders.csv")
    products = json_ing.read("products.json")
    reviews = json_ing.read("reviews.json")

    for name, df in [("customers", customers), ("orders", orders), ("products", products), ("reviews", reviews)]:
        val = DataValidator(df)
        val.check_not_null([c for c in df.columns if c in ("customer_id", "order_id", "product_id", "total_amount")])
        result = val.run()
        if not result.passed:
            logger.warning(f"Validation issues in {name}", extra={"errors": result.errors[:3]})

    cleaner = DataCleaner(orders)
    cleaner.drop_duplicates(subset=["order_id"])
    cleaner.fill_missing("status", method="value", value="Pending")
    cleaner.strip_whitespace()
    orders_clean = cleaner.df
    orders_clean.to_parquet(settings.staging_dir / "orders.parquet", index=False)

    cleaner = DataCleaner(customers)
    cleaner.strip_whitespace(columns=["full_name", "email", "city"])
    cleaner.fill_missing("city", method="value", value="Unknown")
    customers_clean = cleaner.df
    customers_clean.to_parquet(settings.staging_dir / "customers.parquet", index=False)

    products.to_parquet(settings.staging_dir / "products.parquet", index=False)
    reviews.to_parquet(settings.staging_dir / "reviews.parquet", index=False)

    builder = DimensionBuilder()
    fact_builder = FactBuilder()

    dim_cust = builder.build_dim_customer(customers_clean)
    dim_prod = builder.build_dim_product(products)
    dim_date = builder.build_dim_date()
    dim_loc = builder.build_dim_location(customers_clean)

    customer_sk_map = dict(zip(dim_cust["customer_id"], dim_cust.index))
    product_sk_map = dict(zip(dim_prod["product_id"], dim_prod.index))
    date_sk_map = dict(zip(dim_date["full_date"].astype(str), dim_date.index))

    fact_orders = fact_builder.build_fact_orders(orders_clean, customer_sk_map, product_sk_map, date_sk_map)
    fact_builder.build_agg_daily_sales(fact_orders, orders_clean)
    fact_builder.build_agg_category_performance(fact_orders, dim_prod)

    logger.info("=" * 60)
    logger.info("Pipeline Complete")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
