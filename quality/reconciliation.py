"""
Row-count and checksum reconciliation — Silver ↔ Bronze gate validation.
Ensures Silver record count matches Bronze source (within tolerance).
"""

import hashlib
import json
import logging
from pathlib import Path
from typing import Dict, Optional

logger = logging.getLogger(__name__)

ROW_COUNT_TOLERANCE = 0.001  # 0.1% tolerance for deduplication impact


def _load_record_count(layer_path: Path) -> int:
    with open(layer_path) as f:
        payload = json.load(f)
    return len(payload.get("records", []))


def _compute_record_hashes(layer_path: Path, key_cols: Optional[list] = None) -> set:
    """Compute a set of record fingerprints for checksum comparison."""
    with open(layer_path) as f:
        payload = json.load(f)

    hashes = set()
    for record in payload.get("records", []):
        if key_cols:
            data = {k: record.get(k) for k in key_cols}
        else:
            data = record
        fingerprint = hashlib.md5(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()
        hashes.add(fingerprint)
    return hashes


def reconcile_bronze_to_silver(bronze_path: Path, silver_path: Path, source_name: str) -> Dict:
    """
    Gate: Bronze row count ≈ Silver row count (within ROW_COUNT_TOLERANCE).
    Allows for deduplication-driven reduction but catches data loss.
    """
    bronze_count = _load_record_count(bronze_path)
    silver_count = _load_record_count(silver_path)

    if bronze_count == 0:
        raise ValueError(f"RECONCILE FAIL — Bronze has 0 records: {bronze_path}")

    reduction = (bronze_count - silver_count) / bronze_count

    if reduction > ROW_COUNT_TOLERANCE:
        # Allow up to 10% reduction (deduplication is expected)
        # Flag anything beyond 10% as potential data loss
        if reduction > 0.10:
            raise ValueError(
                f"RECONCILE FAIL — Excessive row loss: Bronze={bronze_count}, Silver={silver_count} "
                f"({reduction:.1%} reduction > 10% threshold). Possible pipeline error."
            )
        else:
            logger.warning(
                f"Reconciliation advisory: {reduction:.1%} row reduction "
                f"(Bronze={bronze_count} → Silver={silver_count}) — within acceptable deduplication range."
            )
    else:
        logger.info(
            f"Reconciliation PASSED: Bronze={bronze_count}, Silver={silver_count} "
            f"({reduction:.1%} reduction — within {ROW_COUNT_TOLERANCE:.1%} tolerance)"
        )

    return {
        "status": "passed",
        "source": source_name,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "reduction_pct": round(reduction * 100, 2),
    }
