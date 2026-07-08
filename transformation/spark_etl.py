from typing import Optional, Dict, Any
from pathlib import Path
from config import settings
from config.logging_config import logger


class SparkETL:
    def __init__(self, app_name: str = "RetailFlow"):
        self.app_name = app_name
        self.spark = self._create_spark_session()
        self.dataframes = {}

    def _create_spark_session(self):
        try:
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder
                     .appName(self.app_name)
                     .master(settings.spark_master)
                     .config("spark.driver.memory", settings.spark_driver_memory)
                     .config("spark.sql.adaptive.enabled", "true")
                     .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                     .getOrCreate())
            logger.info("Spark session created")
            return spark
        except ImportError:
            logger.error("PySpark not installed. Install with: pip install pyspark")
            raise
        except Exception as e:
            logger.error("Spark session failed", extra={"error": str(e)})
            raise

    def read_parquet(self, name: str, path: Path) -> "SparkETL":
        from pyspark.sql import DataFrame
        self.dataframes[name] = self.spark.read.parquet(str(path))
        logger.info("Read parquet", extra={"name": name, "rows": self.dataframes[name].count()})
        return self

    def read_staging(self) -> "SparkETL":
        staging = settings.staging_dir
        for f in Path(staging).glob("*.parquet"):
            name = f.stem
            self.read_parquet(name, f)
        return self

    def transform_customers(self) -> "SparkETL":
        from pyspark.sql.functions import col, when, year, month, dayofmonth, datediff, current_date
        df = self.dataframes.get("customers")
        if df is None:
            return self
        df = df.withColumn("signup_year", year(col("signup_date")))
        df = df.withColumn("signup_month", month(col("signup_date")))
        df = df.withColumn("signup_day", dayofmonth(col("signup_date")))
        df = df.withColumn("tenure_days", datediff(current_date(), col("signup_date")))
        self.dataframes["customers"] = df
        logger.info("Transformed customers")
        return self

    def transform_orders(self) -> "SparkETL":
        from pyspark.sql.functions import col, when, year, month, dayofmonth, to_date
        df = self.dataframes.get("orders")
        if df is None:
            return self
        df = df.withColumn("order_date_parsed", to_date(col("order_date"), "yyyy-MM-dd HH:mm:ss"))
        df = df.withColumn("order_year", year(col("order_date_parsed")))
        df = df.withColumn("order_month", month(col("order_date_parsed")))
        df = df.withColumn("order_day", dayofmonth(col("order_date_parsed")))
        df = df.withColumn("is_completed", when(col("status") == "Completed", 1).otherwise(0))
        df = df.withColumn("is_shipped", when(col("status") == "Shipped", 1).otherwise(0))
        df = df.withColumn("is_cancelled", when(col("status") == "Cancelled", 1).otherwise(0))
        self.dataframes["orders"] = df
        logger.info("Transformed orders")
        return self

    def transform_products(self) -> "SparkETL":
        from pyspark.sql.functions import col, when
        df = self.dataframes.get("products")
        if df is None:
            return self
        df = df.withColumn("price_category",
                           when(col("price") < 25, "Budget")
                           .when(col("price") < 100, "Mid-Range")
                           .when(col("price") < 500, "Premium")
                           .otherwise("Luxury"))
        df = df.withColumn("is_low_stock", when(col("stock_quantity") < 10, 1).otherwise(0))
        self.dataframes["products"] = df
        logger.info("Transformed products")
        return self

    def transform_reviews(self) -> "SparkETL":
        from pyspark.sql.functions import col, when, year, month
        df = self.dataframes.get("reviews")
        if df is None:
            return self
        df = df.withColumn("review_year", year(col("review_date")))
        df = df.withColumn("review_month", month(col("review_date")))
        df = df.withColumn("sentiment",
                           when(col("rating") >= 4, "Positive")
                           .when(col("rating") == 3, "Neutral")
                           .otherwise("Negative"))
        self.dataframes["reviews"] = df
        logger.info("Transformed reviews")
        return self

    def run_all(self) -> Dict[str, Any]:
        self.read_staging()
        self.transform_customers()
        self.transform_orders()
        self.transform_products()
        self.transform_reviews()
        row_counts = {name: df.count() for name, df in self.dataframes.items()}
        logger.info("All transformations complete", extra={"counts": str(row_counts)})
        return self.dataframes

    def write_warehouse(self, base_path: Optional[Path] = None) -> Path:
        output = base_path or settings.warehouse_dir
        for name, df in self.dataframes.items():
            path = output / name
            df.write.mode("overwrite").parquet(str(path))
            logger.info("Written to warehouse", extra={"name": name, "path": str(path)})
        return output

    def stop(self):
        if self.spark:
            self.spark.stop()
            logger.info("Spark session stopped")
