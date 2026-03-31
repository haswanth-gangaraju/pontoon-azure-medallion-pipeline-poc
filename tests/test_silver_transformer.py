"""
Tests for SilverTransformer — schema validation, null rate, deduplication.
"""

import json
import tempfile
from pathlib import Path

import pytest

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

from pipeline.silver_transformer import SilverTransformer


SCHEMA_CONFIG = {
    "required_columns": ["interconnector_id", "timestamp", "flow_mw"],
    "nullable_columns": ["capacity_mw"],
    "numeric_columns": ["flow_mw", "capacity_mw"],
    "max_null_rate": 0.05,
}

SAMPLE_RECORDS = [
    {"interconnector_id": "IFA", "timestamp": "2024-01-15T10:00:00Z", "flow_mw": "500", "capacity_mw": "1000", "direction": "export"},
    {"interconnector_id": "IFA", "timestamp": "2024-01-15T10:30:00Z", "flow_mw": "480", "capacity_mw": "1000", "direction": "export"},
    {"interconnector_id": "BritNed", "timestamp": "2024-01-15T10:00:00Z", "flow_mw": "320", "capacity_mw": "700", "direction": "import"},
]


def _write_bronze_file(records, tmp_dir) -> Path:
    path = Path(tmp_dir) / "test_bronze.json"
    with open(path, "w") as f:
        json.dump({
            "_meta": {"source": "interconnectors_live", "ingestion_ts": "2024-01-15T10:00:00Z"},
            "records": records
        }, f)
    return path


def test_transform_happy_path():
    transformer = SilverTransformer(SCHEMA_CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        bronze_path = _write_bronze_file(SAMPLE_RECORDS, tmp)
        transformer.output_root = Path(tmp) / "silver"
        result = transformer.transform(bronze_path, "interconnectors_live")
    assert result["status"] == "success"
    assert result["silver_count"] == 3
    assert result["duplicates_removed"] == 0


def test_transform_deduplicates():
    duped = SAMPLE_RECORDS + [SAMPLE_RECORDS[0]]  # Add duplicate
    transformer = SilverTransformer(SCHEMA_CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        bronze_path = _write_bronze_file(duped, tmp)
        transformer.output_root = Path(tmp) / "silver"
        result = transformer.transform(bronze_path, "interconnectors_live")
    assert result["duplicates_removed"] == 1
    assert result["silver_count"] == 3


def test_transform_fails_missing_column():
    bad_records = [{"timestamp": "2024-01-15T10:00:00Z", "flow_mw": "500"}]  # Missing interconnector_id
    transformer = SilverTransformer(SCHEMA_CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        bronze_path = _write_bronze_file(bad_records, tmp)
        transformer.output_root = Path(tmp) / "silver"
        with pytest.raises(ValueError, match="Schema validation errors"):
            transformer.transform(bronze_path, "interconnectors_live")


def test_transform_fails_high_null_rate():
    # 50% null rate on required column flow_mw
    null_records = [
        {"interconnector_id": "IFA", "timestamp": "2024-01-15T10:00:00Z", "flow_mw": None, "direction": "export"},
        {"interconnector_id": "IFA", "timestamp": "2024-01-15T10:30:00Z", "flow_mw": None, "direction": "export"},
        {"interconnector_id": "BritNed", "timestamp": "2024-01-15T10:00:00Z", "flow_mw": "320", "direction": "import"},
        {"interconnector_id": "BritNed", "timestamp": "2024-01-15T10:30:00Z", "flow_mw": "300", "direction": "import"},
    ]
    transformer = SilverTransformer(SCHEMA_CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        bronze_path = _write_bronze_file(null_records, tmp)
        transformer.output_root = Path(tmp) / "silver"
        with pytest.raises(ValueError, match="Null rate"):
            transformer.transform(bronze_path, "interconnectors_live")


def test_transform_numeric_coercion():
    records = [
        {"interconnector_id": "IFA", "timestamp": "2024-01-15T10:00:00Z", "flow_mw": "not_a_number", "capacity_mw": "1000"},
    ]
    transformer = SilverTransformer(SCHEMA_CONFIG)
    with tempfile.TemporaryDirectory() as tmp:
        bronze_path = _write_bronze_file(records, tmp)
        transformer.output_root = Path(tmp) / "silver"
        result = transformer.transform(bronze_path, "interconnectors_live")
    assert result["coerce_failures"] == 1
