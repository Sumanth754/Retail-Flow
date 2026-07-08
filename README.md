# RetailFlow — Enterprise Data Engineering Platform

[![Python](https://img.shields.io/badge/Python-3.11%2B-blue)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.109-green)](https://fastapi.tiangolo.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue)](https://postgresql.org)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-orange)](https://spark.apache.org)
[![Airflow](https://img.shields.io/badge/Airflow-2.8-red)](https://airflow.apache.org)
[![License](https://img.shields.io/badge/License-MIT-yellow)](LICENSE)

Production-grade end-to-end Data Engineering platform built with Python, demonstrating modern data pipeline architecture, Star Schema warehousing, and interactive dashboards.

---

## Architecture Overview

```
                     ┌──────────────────────────────────────────┐
                     │            Data Sources                  │
                     │  ┌────────┐  ┌────────┐  ┌───────────┐  │
                     │  │  CSVs  │  │  JSON  │  │  REST API │  │
                     │  └───┬────┘  └───┬────┘  └─────┬─────┘  │
                     └──────┼──────────┼──────────────┼────────┘
                            │          │              │
                     ┌──────▼──────────▼──────────────▼────────┐
                     │          Ingestion Layer                 │
                     │  (pandas, requests, parquet staging)     │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │      Validation & Cleaning Layer          │
                     │  (null checks, ranges, outliers, dates)  │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │     Transformation Layer (PySpark)        │
                     │  (enrichment, aggregations, feature eng) │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │     Star Schema Warehouse                 │
                     │  ┌──────────┐  ┌──────────┐              │
                     │  │dim_cust  │  │dim_prod  │              │
                     │  └────┬─────┘  └────┬─────┘              │
                     │       │             │                    │
                     │  ┌────▼─────────────▼─────┐              │
                     │  │     fact_orders        │              │
                     │  └────┬─────────────┬─────┘              │
                     │       │             │                    │
                     │  ┌────▼─────┐  ┌────▼─────┐              │
                     │  │dim_date  │  │dim_loc   │              │
                     │  └──────────┘  └──────────┘              │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │     Analytics Aggregates                  │
                     │  agg_daily_sales / agg_category_perf     │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │        FastAPI REST Layer                 │
                     │  (query endpoints, pipeline control)     │
                     └──────────────────┬───────────────────────┘
                                        │
                     ┌──────────────────▼───────────────────────┐
                     │     Interactive Dashboard (HTML/JS)       │
                     │  (Chart.js, real-time stats, schema)     │
                     └──────────────────────────────────────────┘
```

---

## Tech Stack

| Technology | Purpose |
|---|---|
| **Python** | Core programming language |
| **Pandas** | Data ingestion, validation, cleaning |
| **PySpark** | Distributed ETL transformations |
| **Apache Airflow** | Pipeline orchestration & scheduling |
| **FastAPI** | REST API for querying processed data |
| **PostgreSQL** | Relational data warehouse (schema defined) |
| **Parquet** | Columnar storage format for staging/warehouse |
| **Chart.js** | Interactive dashboard visualizations |

---

## Project Structure

```
D:\RetailFlow\
├── api/                    # FastAPI application
│   ├── main.py            # API endpoints & middleware
│   ├── templates/         # Dashboard HTML templates
│   └── static/            # Static assets
├── config/                # Configuration & logging
│   ├── settings.py        # Pydantic settings (env-based)
│   └── logging_config.py  # Structured JSON logging
├── data/
│   ├── sample/            # Generated sample datasets
│   ├── raw/               # Raw ingested data (parquet)
│   ├── staging/           # Cleaned staging data (parquet)
│   └── warehouse/         # Star Schema warehouse (parquet)
├── docs/                  # Documentation
├── ingestion/             # Data ingestion layer
│   ├── base_ingestor.py   # Abstract base class
│   ├── csv_ingestor.py    # CSV reader
│   ├── json_ingestor.py   # JSON reader
│   ├── api_ingestor.py    # REST API fetcher
│   └── orchestrator.py    # Ingestion coordinator
├── logs/                  # Application logs (JSON format)
├── orchestration/         # Airflow DAGs
│   └── dags/              # Pipeline DAG definitions
├── scripts/               # Utility scripts
│   ├── generate_sample_data.py  # Dataset generator
│   └── run_pipeline.py    # Full pipeline runner
├── tests/                 # Unit tests
│   ├── test_ingestion.py
│   ├── test_validation.py
│   └── test_warehouse.py
├── transformation/        # ETL transformations
│   ├── spark_etl.py       # PySpark transformations
│   └── incremental.py     # Incremental loading (watermarks)
├── validation/            # Data quality
│   ├── validator.py       # Validation rules engine
│   └── cleaning.py        # Data cleaning operations
├── warehouse/             # Star Schema models
│   ├── models.py          # Schema definitions & DDL
│   ├── dimensions.py      # Dimension table builder
│   └── facts.py           # Fact table & aggregates
├── .env.example           # Environment template
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Quick Start

### Prerequisites

- Python 3.11+
- PostgreSQL (optional — warehouse runs on parquet files without it)

### Installation

```bash
# 1. Clone / navigate to project
cd D:\RetailFlow

# 2. Create virtual environment
python -m venv venv
.\venv\Scripts\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure environment
copy .env.example .env
# Edit .env if needed (defaults work for local development)
```

### Run the full pipeline

```bash
python scripts\run_pipeline.py
```

This will:
1. Generate sample data (500 customers, 100 products, 5000 orders, 3000 reviews)
2. Ingest from CSV, JSON, and API sources
3. Validate and clean the data
4. Build Star Schema warehouse (dimensions + facts)
5. Generate analytics aggregates

### Start the API & Dashboard

```bash
uvicorn api.main:app --reload --host 0.0.0.0 --port 8000
```

Open http://localhost:8000 in your browser to see the interactive dashboard.

### API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/health` | System health check |
| GET | `/api/v1/summary` | Dataset summary & counts |
| GET | `/api/v1/orders` | Fact orders (filterable) |
| GET | `/api/v1/customers` | Customer dimension |
| GET | `/api/v1/products` | Product dimension (filterable by category) |
| GET | `/api/v1/daily-sales` | Daily sales aggregates |
| GET | `/api/v1/category-performance` | Category performance |
| POST | `/api/v1/pipeline/run` | Trigger full ETL pipeline |
| GET | `/api/v1/pipeline/status` | Warehouse file status |

### Query Examples

```python
import requests

API = "http://localhost:8000/api/v1"

# Get summary
print(requests.get(f"{API}/summary").json())

# Filter orders by status and minimum amount
orders = requests.get(f"{API}/orders", params={
    "status": "Completed",
    "min_amount": 100,
    "limit": 50
}).json()

# Get category performance
categories = requests.get(f"{API}/category-performance").json()
```

### Run Tests

```bash
python -m pytest tests/ -v
```

---

## Star Schema Design

### Dimension Tables

- **dim_customer** — Customer demographics, signup date, tenure
- **dim_product** — Product attributes, category, pricing tier, stock status
- **dim_date** — Calendar dimension with year, quarter, month, day, weekend flags
- **dim_location** — Geographic hierarchy (city → state → region → country)

### Fact Table

- **fact_orders** — Transaction facts with foreign keys to all dimensions, measures (quantity, unit_price, total_amount), and status flags

### Aggregate Tables

- **agg_daily_sales** — Daily revenue, order count, average order value, units sold
- **agg_category_performance** — Monthly revenue and orders by category

---

## Key Features

- **Multi-format Ingestion** — CSVs, JSON files, REST APIs with pagination
- **Data Validation** — Null checks, range validation, schema enforcement, custom rules
- **Data Cleaning** — Duplicate removal, missing value imputation, outlier detection (IQR), date standardization, string cleaning
- **Incremental Loading** — Watermark-based approach for processing only new/changed data
- **Structured Logging** — JSON-formatted logs with severity, module, timestamp, and context
- **Configuration** — Environment variables via pydantic-settings
- **Interactive Dashboard** — Real-time metrics, revenue trends, category breakdown, Star Schema visualization
- **Type Safety** — Full type hints throughout the codebase

---

## Interview Questions Covered

### Data Engineering Concepts
- What is Star Schema and why is it used in data warehousing?
- Explain the difference between ETL and ELT
- What is incremental loading and how do you implement it?
- How do you handle slowly changing dimensions (SCDs)?
- What is the role of a data catalog in data engineering?

### Technology Questions
- Why Parquet over CSV for data storage?
- How does PySpark differ from Pandas for large-scale data processing?
- Explain Airflow DAG structure and task dependencies
- What is FastAPI and how does it compare to Flask?
- How would you optimize a PySpark job that is running slowly?

### System Design
- Design a data pipeline that processes 10M records daily
- How would you ensure data quality in a production pipeline?
- Explain the CAP theorem in the context of data warehouses
- How would you handle schema evolution in a data lake?

---

## Git Commit Milestones

```
1. Initial project scaffolding (config, logging, structure)
2. Sample data generation and ingestion layer
3. Data validation and cleaning modules
4. PySpark ETL transformations
5. Incremental loading with watermarks
6. Star Schema warehouse (dimensions, facts, aggregates)
7. Airflow DAG orchestration
8. FastAPI REST API
9. Interactive dashboard UI
10. Unit tests and coverage
11. README and documentation
```

---

## License

MIT

---

## Author

**Lomati Sumanth Kumar Reddy** — Data Engineer

For questions or collaboration: lomati.sumanthreddy6@gmail.com
