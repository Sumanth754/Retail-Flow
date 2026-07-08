from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing import Optional


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", case_sensitive=False)

    project_name: str = "RetailFlow"
    environment: str = "development"
    debug: bool = True
    log_level: str = "INFO"

    db_host: str = "localhost"
    db_port: int = 5432
    db_name: str = "retailflow"
    db_user: str = "postgres"
    db_password: str = "postgres"
    db_schema: str = "public"

    airflow_home: str = "./orchestration"
    spark_master: str = "local[*]"
    spark_driver_memory: str = "2g"

    api_host: str = "0.0.0.0"
    api_port: int = 8000

    raw_data_path: str = "./data/raw"
    staging_data_path: str = "./data/staging"
    warehouse_data_path: str = "./data/warehouse"
    sample_data_path: str = "./data/sample"

    retail_api_base_url: str = "https://fakestoreapi.com"

    @property
    def db_url(self) -> str:
        return f"postgresql://{self.db_user}:{self.db_password}@{self.db_host}:{self.db_port}/{self.db_name}"

    @property
    def db_url_async(self) -> str:
        return f"postgresql+asyncpg://{self.db_user}:{self.db_password}@{self.db_host}:{self.db_port}/{self.db_name}"

    @property
    def project_root(self) -> Path:
        return Path(__file__).resolve().parent.parent

    @property
    def raw_dir(self) -> Path:
        return self.project_root / self.raw_data_path

    @property
    def staging_dir(self) -> Path:
        return self.project_root / self.staging_data_path

    @property
    def warehouse_dir(self) -> Path:
        return self.project_root / self.warehouse_data_path

    @property
    def sample_dir(self) -> Path:
        return self.project_root / self.sample_data_path

    @property
    def logs_dir(self) -> Path:
        return self.project_root / "logs"
