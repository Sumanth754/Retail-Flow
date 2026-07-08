"""
RetailFlow Pipeline DAG

Orchestrates the full ETL pipeline:
1. Ingest data from CSV/JSON/API sources
2. Validate and clean data
3. Transform via PySpark
4. Build Star Schema warehouse
5. Generate analytics aggregates
"""
from datetime import datetime, timedelta
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from config.logging_config import logger

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.dummy import DummyOperator
    AIRFLOW_AVAILABLE = True
except ImportError:
    AIRFLOW_AVAILABLE = False
    logger.warning("Airflow not installed — DAG definitions available for Airflow deployment only")


default_args = {
    "owner": "retailflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}


def ingest_task(**context):
    from ingestion.orchestrator import IngestionOrchestrator
    orchestrator = IngestionOrchestrator()
    results = orchestrator.ingest_all(copy_to_raw=True)
    context["ti"].xcom_push(key="ingestion_summary", value=json.dumps(orchestrator.get_summary()))
    logger.info("Ingestion task complete")


def validate_task(**context):
    from ingestion.orchestrator import IngestionOrchestrator
    from validation.validator import DataValidator
    orchestrator = IngestionOrchestrator()
    results = orchestrator.ingest_all(copy_to_raw=False)
    issues = {}
    for name, df in results.items():
        validator = DataValidator(df)
        validator.check_not_null([c for c in df.columns if c in ("customer_id", "order_id", "product_id", "total_amount")])
        result = validator.run()
        issues[name] = {"passed": result.passed, "errors": len(result.errors), "warnings": len(result.warnings)}
    context["ti"].xcom_push(key="validation_results", value=json.dumps(issues))
    logger.info("Validation task complete")


def clean_task(**context):
    from ingestion import CsvIngestor, JsonIngestor
    from validation.cleaning import DataCleaner
    from config import settings
    from pathlib import Path
    import pandas as pd

    sample_dir = settings.sample_dir
    ingestor_csv = CsvIngestor(sample_dir)
    ingestor_json = JsonIngestor(sample_dir)

    customers = ingestor_csv.read("customers.csv")
    orders = ingestor_csv.read("orders.csv")
    products = ingestor_json.read("products.json")
    reviews = ingestor_json.read("reviews.json")

    cleaner = DataCleaner(orders)
    cleaner.drop_duplicates(subset=["order_id"]).fill_missing("status", method="value", value="Pending")
    orders_clean = cleaner.df
    orders_clean.to_parquet(settings.staging_dir / "orders.parquet", index=False)

    cleaner = DataCleaner(customers)
    cleaner.strip_whitespace(columns=["full_name", "email", "city"]).fill_missing("city", method="value", value="Unknown")
    customers_clean = cleaner.df
    customers_clean.to_parquet(settings.staging_dir / "customers.parquet", index=False)

    products.to_parquet(settings.staging_dir / "products.parquet", index=False)
    reviews.to_parquet(settings.staging_dir / "reviews.parquet", index=False)

    logger.info("Cleaning task complete")


def warehouse_task(**context):
    from warehouse.dimensions import DimensionBuilder
    from warehouse.facts import FactBuilder
    import pandas as pd

    builder = DimensionBuilder()
    fact_builder = FactBuilder()
    staging = pd.read_parquet
    customers = staging(str(settings.staging_dir / "customers.parquet"))
    orders = staging(str(settings.staging_dir / "orders.parquet"))
    products = staging(str(settings.staging_dir / "products.parquet"))

    dim_cust = builder.build_dim_customer(customers)
    dim_prod = builder.build_dim_product(products)
    dim_date = builder.build_dim_date()
    dim_loc = builder.build_dim_location(customers)

    customer_sk_map = dict(zip(dim_cust["customer_id"], dim_cust.index))
    product_sk_map = dict(zip(dim_prod["product_id"], dim_prod.index))
    date_sk_map = dict(zip(dim_date["full_date"].astype(str), dim_date.index))

    fact_orders = fact_builder.build_fact_orders(orders, customer_sk_map, product_sk_map, date_sk_map)

    fact_builder.build_agg_daily_sales(fact_orders, orders)
    fact_builder.build_agg_category_performance(fact_orders, dim_prod)
    logger.info("Warehouse build complete")


dag_kwargs = dict(
    dag_id="retailflow_pipeline",
    default_args=default_args,
    description="RetailFlow end-to-end ETL pipeline",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["retailflow", "etl"],
)

if AIRFLOW_AVAILABLE:
    dag = DAG(**dag_kwargs)

    start = DummyOperator(task_id="start", dag=dag)

    ingest = PythonOperator(
        task_id="ingest_data",
        python_callable=ingest_task,
        provide_context=True,
        dag=dag,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_task,
        provide_context=True,
        dag=dag,
    )

    clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_task,
        dag=dag,
    )

    warehouse = PythonOperator(
        task_id="build_warehouse",
        python_callable=warehouse_task,
        dag=dag,
    )

    end = DummyOperator(task_id="end", dag=dag)

    start >> ingest >> validate >> clean >> warehouse >> end

else:
    dag = DAG(**dag_kwargs) if AIRFLOW_AVAILABLE else None
