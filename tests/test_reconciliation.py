"""
Tests for reconciliation gate — Bronze/Silver row-count tolerance checks.
"""

import json
import tempfile
from pathlib import Path

import pytest

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

from quality.reconciliation import reconcile_bronze_to_silver


def _write_layer_file(records, path):
    with open(path, "w") as f:
        json.dump({"_meta": {}, "records": records}, f)


def test_reconciliation_passes_identical_counts():
    records = [{"id": i, "val": i * 10} for i in range(100)]
    with tempfile.TemporaryDirectory() as tmp:
        bronze = Path(tmp) / "bronze.json"
        silver = Path(tmp) / "silver.json"
        _write_layer_file(records, bronze)
        _write_layer_file(records, silver)
        result = reconcile_bronze_to_silver(bronze, silver, "test_source")
    assert result["status"] == "passed"
    assert result["reduction_pct"] == 0.0


def test_reconciliation_passes_with_small_dedup():
    """2% dedup reduction should pass."""
    bronze_records = [{"id": i, "val": i} for i in range(100)]
    silver_records = [{"id": i, "val": i} for i in range(98)]  # 2% reduction
    with tempfile.TemporaryDirectory() as tmp:
        bronze = Path(tmp) / "bronze.json"
        silver = Path(tmp) / "silver.json"
        _write_layer_file(bronze_records, bronze)
        _write_layer_file(silver_records, silver)
        result = reconcile_bronze_to_silver(bronze, silver, "test_source")
    assert result["status"] == "passed"


def test_reconciliation_fails_on_large_data_loss():
    """50% loss should fail."""
    bronze_records = [{"id": i} for i in range(100)]
    silver_records = [{"id": i} for i in range(50)]
    with tempfile.TemporaryDirectory() as tmp:
        bronze = Path(tmp) / "bronze.json"
        silver = Path(tmp) / "silver.json"
        _write_layer_file(bronze_records, bronze)
        _write_layer_file(silver_records, silver)
        with pytest.raises(ValueError, match="Excessive row loss"):
            reconcile_bronze_to_silver(bronze, silver, "test_source")


def test_reconciliation_fails_on_empty_bronze():
    with tempfile.TemporaryDirectory() as tmp:
        bronze = Path(tmp) / "bronze.json"
        silver = Path(tmp) / "silver.json"
        _write_layer_file([], bronze)
        _write_layer_file([], silver)
        with pytest.raises(ValueError, match="0 records"):
            reconcile_bronze_to_silver(bronze, silver, "test_source")
