import pytest
import pandas as pd
import tempfile
from pathlib import Path
from ingestion.csv_ingestor import CsvIngestor
from ingestion.json_ingestor import JsonIngestor
from ingestion.base_ingestor import BaseIngestor


class TestCsvIngestor:
    def test_read_csv(self, tmp_path):
        csv_path = tmp_path / "test.csv"
        csv_path.write_text("id,name\n1,Alice\n2,Bob\n")
        ingestor = CsvIngestor(tmp_path)
        df = ingestor.read(str(csv_path))
        assert len(df) == 2
        assert list(df.columns) == ["id", "name"]

    def test_preview(self, tmp_path):
        csv_path = tmp_path / "test.csv"
        csv_path.write_text("id,name\n1,Alice\n2,Bob\n3,Charlie\n")
        ingestor = CsvIngestor(tmp_path)
        ingestor.read(str(csv_path))
        preview = ingestor.preview(2)
        assert len(preview) == 2


class TestJsonIngestor:
    def test_read_json(self, tmp_path):
        json_path = tmp_path / "test.json"
        json_path.write_text('[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]')
        ingestor = JsonIngestor(tmp_path)
        df = ingestor.read(str(json_path))
        assert len(df) == 2
        assert list(df.columns) == ["id", "name"]

    def test_empty_raises(self, tmp_path):
        ingestor = JsonIngestor(tmp_path)
        with pytest.raises(ValueError):
            ingestor.preview()


class TestBaseIngestor:
    def test_to_staging(self, tmp_path):
        csv_path = tmp_path / "test.csv"
        csv_path.write_text("col\n1\n2\n3\n")
        ingestor = CsvIngestor(tmp_path)
        ingestor.read(str(csv_path))
        staging = tmp_path / "staging"
        staging.mkdir()
        result = ingestor.to_staging("test_out.parquet", staging)
        assert result.exists()
