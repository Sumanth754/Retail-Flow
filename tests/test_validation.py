import pytest
import pandas as pd
import numpy as np
from validation.validator import DataValidator, validate_dataset
from validation.cleaning import DataCleaner


class TestDataValidator:
    def test_check_not_null_pass(self):
        df = pd.DataFrame({"id": [1, 2, 3], "name": ["A", "B", "C"]})
        result = DataValidator(df).check_not_null(["id"]).run()
        assert result.passed

    def test_check_not_null_fail(self):
        df = pd.DataFrame({"id": [1, None, 3]})
        result = DataValidator(df).check_not_null(["id"]).run()
        assert not result.passed
        assert result.failed_checks == 1

    def test_check_unique_finds_duplicates(self):
        df = pd.DataFrame({"id": [1, 1, 2]})
        result = DataValidator(df).check_unique(["id"]).run()
        assert result.passed  # duplicates are warnings, not failures

    def test_check_range_out_of_bounds(self):
        df = pd.DataFrame({"value": [-1, 5, 100]})
        result = DataValidator(df).check_range("value", min_val=0, max_val=50).run()
        assert not result.passed

    def test_check_schema_mismatch(self):
        df = pd.DataFrame({"id": [1, 2]})
        result = DataValidator(df).check_schema({"id": "int64", "name": "object"}).run()
        assert not result.passed  # missing column

    def test_custom_check(self):
        df = pd.DataFrame({"val": [10, 20, 30]})
        result = DataValidator(df).check_custom("all_positive", lambda d: (d["val"] > 0).all()).run()
        assert result.passed

    def test_validate_dataset_helper(self):
        df = pd.DataFrame({"id": [1, None], "price": [10, 20]})
        rules = {"not_null": ["id"], "range": {"price": {"min": 0}}}
        result = validate_dataset(df, rules)
        assert not result.passed


class TestDataCleaner:
    def test_drop_duplicates(self):
        df = pd.DataFrame({"id": [1, 1, 2], "val": [10, 10, 20]})
        cleaner = DataCleaner(df).drop_duplicates()
        assert len(cleaner.df) == 2

    def test_fill_missing_value(self):
        df = pd.DataFrame({"val": [1, None, 3]})
        cleaner = DataCleaner(df).fill_missing("val", method="value", value=0)
        assert cleaner.df["val"].isnull().sum() == 0
        assert cleaner.df["val"].iloc[1] == 0

    def test_fill_missing_mean(self):
        df = pd.DataFrame({"val": [1.0, None, 3.0]})
        cleaner = DataCleaner(df).fill_missing("val", method="mean")
        assert cleaner.df["val"].iloc[1] == 2.0

    def test_remove_outliers(self):
        df = pd.DataFrame({"val": [10, 12, 11, 13, 100]})
        cleaner = DataCleaner(df).remove_outliers_iqr("val")
        assert 100 not in cleaner.df["val"].values

    def test_strip_whitespace(self):
        df = pd.DataFrame({"name": ["  Alice  ", " Bob "]})
        cleaner = DataCleaner(df).strip_whitespace()
        assert cleaner.df["name"].iloc[0] == "Alice"

    def test_rename_columns(self):
        df = pd.DataFrame({"old": [1, 2]})
        cleaner = DataCleaner(df).rename_columns({"old": "new"})
        assert "new" in cleaner.df.columns

    def test_cleaning_log(self):
        df = pd.DataFrame({"val": [1, None, 3]})
        cleaner = DataCleaner(df).fill_missing("val", method="value", value=0)
        assert len(cleaner.cleaning_log) == 1
