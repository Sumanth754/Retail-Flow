from dataclasses import dataclass, field
from typing import List


@dataclass
class StarSchemaModel:
    fact_table: str
    dimension_tables: List[str] = field(default_factory=list)
    measures: List[str] = field(default_factory=list)

    def describe(self) -> str:
        lines = [f"Fact Table: {self.fact_table}"]
        lines.append(f"Dimensions: {', '.join(self.dimension_tables)}")
        lines.append(f"Measures: {', '.join(self.measures)}")
        return "\n".join(lines)


RETAIL_STAR_SCHEMA = StarSchemaModel(
    fact_table="fact_orders",
    dimension_tables=["dim_customer", "dim_product", "dim_date", "dim_location"],
    measures=["total_amount", "quantity", "unit_price"],
)

RETAIL_STAR_SCHEMA_SQL = """
-- ============================================
-- RetailFlow Star Schema DDL
-- ============================================

-- Dimension: Customer
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk SERIAL PRIMARY KEY,
    customer_id INT NOT NULL,
    full_name VARCHAR(255),
    email VARCHAR(255),
    city VARCHAR(100),
    signup_date TIMESTAMP,
    signup_year INT,
    signup_month INT,
    tenure_days INT,
    effective_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    end_date TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE
);

-- Dimension: Product
CREATE TABLE IF NOT EXISTS dim_product (
    product_sk SERIAL PRIMARY KEY,
    product_id INT NOT NULL,
    product_name VARCHAR(255),
    category VARCHAR(100),
    price DECIMAL(12, 2),
    stock_quantity INT,
    supplier VARCHAR(255),
    price_category VARCHAR(50),
    is_low_stock INT DEFAULT 0
);

-- Dimension: Date
CREATE TABLE IF NOT EXISTS dim_date (
    date_sk SERIAL PRIMARY KEY,
    full_date DATE NOT NULL,
    year INT,
    quarter INT,
    month INT,
    month_name VARCHAR(20),
    day INT,
    day_of_week INT,
    day_name VARCHAR(20),
    is_weekend BOOLEAN
);

-- Dimension: Location
CREATE TABLE IF NOT EXISTS dim_location (
    location_sk SERIAL PRIMARY KEY,
    city VARCHAR(100),
    state VARCHAR(100),
    region VARCHAR(100),
    country VARCHAR(100) DEFAULT 'USA'
);

-- Fact: Orders
CREATE TABLE IF NOT EXISTS fact_orders (
    order_sk SERIAL PRIMARY KEY,
    order_id INT NOT NULL,
    customer_sk INT REFERENCES dim_customer(customer_sk),
    product_sk INT REFERENCES dim_product(product_sk),
    date_sk INT REFERENCES dim_date(date_sk),
    location_sk INT REFERENCES dim_location(location_sk),
    quantity INT,
    unit_price DECIMAL(12, 2),
    total_amount DECIMAL(14, 2),
    payment_method VARCHAR(50),
    status VARCHAR(50),
    is_completed INT DEFAULT 0,
    is_shipped INT DEFAULT 0,
    is_cancelled INT DEFAULT 0,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Analytics: Daily Sales Summary
CREATE TABLE IF NOT EXISTS agg_daily_sales (
    date_sk INT REFERENCES dim_date(date_sk),
    total_orders INT,
    total_revenue DECIMAL(14, 2),
    avg_order_value DECIMAL(12, 2),
    total_units_sold INT,
    PRIMARY KEY (date_sk)
);

-- Analytics: Category Performance
CREATE TABLE IF NOT EXISTS agg_category_performance (
    category VARCHAR(100),
    year INT,
    month INT,
    total_revenue DECIMAL(14, 2),
    total_orders INT,
    avg_rating DECIMAL(3, 2),
    PRIMARY KEY (category, year, month)
);
"""
