import pytest
import pandas as pd
import tempfile
from pathlib import Path
from warehouse.dimensions import DimensionBuilder
from warehouse.facts import FactBuilder
from warehouse.models import StarSchemaModel, RETAIL_STAR_SCHEMA, RETAIL_STAR_SCHEMA_SQL


class TestStarSchemaModel:
    def test_model_creation(self):
        model = StarSchemaModel(fact_table="fact_test", dimension_tables=["dim_a"], measures=["val"])
        desc = model.describe()
        assert "fact_test" in desc
        assert "dim_a" in desc

    def test_retail_schema_defined(self):
        assert RETAIL_STAR_SCHEMA.fact_table == "fact_orders"
        assert len(RETAIL_STAR_SCHEMA.dimension_tables) == 4
        assert "Star Schema" in RETAIL_STAR_SCHEMA_SQL


class TestDimensionBuilder:
    def test_build_dim_customer(self, tmp_path):
        df = pd.DataFrame({"customer_id": [1, 2], "full_name": ["A", "B"],
                           "email": ["a@e.com", "b@e.com"], "city": ["NYC", "LA"],
                           "signup_date": ["2024-01-01", "2024-06-15"]})
        builder = DimensionBuilder(tmp_path)
        dim = builder.build_dim_customer(df)
        assert "signup_year" in dim.columns
        assert len(dim) == 2
        assert (tmp_path / "dim_customer.parquet").exists()

    def test_build_dim_product(self, tmp_path):
        df = pd.DataFrame({"product_id": [1, 2], "product_name": ["A", "B"],
                           "category": ["Electronics", "Books"], "price": [50.0, 15.0],
                           "stock_quantity": [100, 5], "supplier": ["S1", "S2"]})
        builder = DimensionBuilder(tmp_path)
        dim = builder.build_dim_product(df)
        assert "price_category" in dim.columns
        assert "is_low_stock" in dim.columns
        assert dim["is_low_stock"].iloc[1] == 1

    def test_build_dim_date(self, tmp_path):
        builder = DimensionBuilder(tmp_path)
        dim = builder.build_dim_date("2024-01-01", "2024-01-05")
        assert len(dim) == 5
        assert "is_weekend" in dim.columns

    def test_build_dim_location(self, tmp_path):
        df = pd.DataFrame({"customer_id": [1, 2], "city": ["NYC", "LA"], "full_name": ["A", "B"],
                           "email": ["a@e.com", "b@e.com"], "signup_date": ["2024-01-01", "2024-06-15"]})
        builder = DimensionBuilder(tmp_path)
        dim = builder.build_dim_location(df)
        assert len(dim) == 2
        assert "country" in dim.columns


class TestFactBuilder:
    def test_build_fact_orders(self, tmp_path):
        dim_cust = pd.DataFrame({"customer_id": [1, 2]})
        dim_prod = pd.DataFrame({"product_id": [1, 2]})
        dim_date = pd.DataFrame({"full_date": pd.to_datetime(["2024-01-01"])})
        dim_date["full_date"] = dim_date["full_date"].astype(str)

        orders = pd.DataFrame({
            "order_id": [101, 102], "customer_id": [1, 2], "product_id": [1, 2],
            "quantity": [2, 1], "unit_price": [25.0, 50.0], "total_amount": [50.0, 50.0],
            "payment_method": ["CC", "UPI"], "status": ["Completed", "Pending"],
            "order_date": ["2024-01-01", "2024-01-01"],
            "is_completed": [1, 0], "is_shipped": [0, 0], "is_cancelled": [0, 0],
        })

        c_map = {1: 0, 2: 1}
        p_map = {1: 0, 2: 1}
        d_map = {"2024-01-01": 0}

        builder = FactBuilder(tmp_path)
        fact = builder.build_fact_orders(orders, c_map, p_map, d_map)
        assert len(fact) == 2
        assert "customer_sk" in fact.columns
