from typing import Dict, List, Optional, Any, Callable
from dataclasses import dataclass, field
import pandas as pd
from config.logging_config import logger


@dataclass
class ValidationResult:
    passed: bool = True
    total_checks: int = 0
    failed_checks: int = 0
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


class DataValidator:
    def __init__(self, df: pd.DataFrame):
        self.df = df
        self.results = ValidationResult()

    def check_not_null(self, columns: List[str]) -> "DataValidator":
        for col in columns:
            if col not in self.df.columns:
                self.results.errors.append(f"Column '{col}' not found")
                self.results.failed_checks += 1
                continue
            null_count = self.df[col].isnull().sum()
            self.results.total_checks += 1
            if null_count > 0:
                self.results.errors.append(f"Column '{col}' has {null_count} null values")
                self.results.failed_checks += 1
        return self

    def check_unique(self, columns: List[str]) -> "DataValidator":
        for col in columns:
            if col not in self.df.columns:
                self.results.errors.append(f"Column '{col}' not found")
                self.results.failed_checks += 1
                continue
            dup_count = self.df[col].duplicated().sum()
            self.results.total_checks += 1
            if dup_count > 0:
                self.results.warnings.append(f"Column '{col}' has {dup_count} duplicates")
        return self

    def check_range(self, column: str, min_val: Optional[float] = None, max_val: Optional[float] = None) -> "DataValidator":
        if column not in self.df.columns:
            self.results.errors.append(f"Column '{column}' not found")
            self.results.failed_checks += 1
            return self
        self.results.total_checks += 1
        col = self.df[column]
        if min_val is not None and col.min() < min_val:
            self.results.errors.append(f"Column '{column}' below min {min_val}: found {col.min()}")
            self.results.failed_checks += 1
        if max_val is not None and col.max() > max_val:
            self.results.errors.append(f"Column '{column}' above max {max_val}: found {col.max()}")
            self.results.failed_checks += 1
        return self

    def check_custom(self, name: str, func: Callable[[pd.DataFrame], bool], error_msg: str = "") -> "DataValidator":
        self.results.total_checks += 1
        try:
            if not func(self.df):
                self.results.errors.append(error_msg or f"Custom check '{name}' failed")
                self.results.failed_checks += 1
        except Exception as e:
            self.results.errors.append(f"Custom check '{name}' raised: {e}")
            self.results.failed_checks += 1
        return self

    def check_schema(self, expected_schema: Dict[str, str]) -> "DataValidator":
        for col, dtype in expected_schema.items():
            self.results.total_checks += 1
            if col not in self.df.columns:
                self.results.errors.append(f"Missing column: '{col}'")
                self.results.failed_checks += 1
            else:
                actual = str(self.df[col].dtype)
                if actual != dtype:
                    self.results.warnings.append(f"Column '{col}' type mismatch: expected {dtype}, got {actual}")
        return self

    def run(self) -> ValidationResult:
        self.results.passed = self.results.failed_checks == 0
        level = "PASSED" if self.results.passed else "FAILED"
        logger.info(f"Validation {level}", extra={
            "total_checks": self.results.total_checks,
            "failed": self.results.failed_checks,
            "warnings": len(self.results.warnings),
        })
        return self.results


def validate_dataset(df: pd.DataFrame, rules: Optional[Dict] = None) -> ValidationResult:
    validator = DataValidator(df)
    if rules:
        if "not_null" in rules:
            validator.check_not_null(rules["not_null"])
        if "unique" in rules:
            validator.check_unique(rules["unique"])
        if "range" in rules:
            for col, limits in rules["range"].items():
                validator.check_range(col, limits.get("min"), limits.get("max"))
    return validator.run()
