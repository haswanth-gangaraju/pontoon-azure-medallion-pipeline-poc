"""
Schema validator — checks column presence, types, and null rates on Bronze records.
Used as the Bronze → Silver gate.
"""

import json
import logging
from pathlib import Path
from typing import Dict, List

logger = logging.getLogger(__name__)


def validate_bronze_schema(bronze_path: Path, schema_config: Dict) -> Dict:
    """
    Validate Bronze file against expected schema.
    Returns validation result dict; raises ValueError on hard failures.
    """
    with open(bronze_path) as f:
        payload = json.load(f)
    records = payload.get("records", [])

    if not records:
        raise ValueError(f"Schema validation FAIL — No records in Bronze file: {bronze_path}")

    required_cols = schema_config.get("required_columns", [])
    numeric_cols = schema_config.get("numeric_columns", [])
    max_null_rate = schema_config.get("max_null_rate", 0.05)

    # --- Column presence ---
    first = records[0]
    actual_cols = set(first.keys())
    missing = [c for c in required_cols if c not in actual_cols]
    if missing:
        raise ValueError(f"Schema validation FAIL — Missing columns: {missing}")

    # --- Null rate check on required columns ---
    n = len(records)
    null_violations: List[str] = []
    for col in required_cols:
        null_count = sum(1 for r in records if r.get(col) is None or r.get(col) == "")
        null_rate = null_count / n
        if null_rate > max_null_rate:
            null_violations.append(f"{col}: {null_rate:.1%} > {max_null_rate:.1%}")

    if null_violations:
        raise ValueError(f"Schema validation FAIL — Null rate violations: {null_violations}")

    # --- Numeric coercibility check ---
    coerce_failures = []
    for col in numeric_cols:
        for i, r in enumerate(records[:50]):  # Spot-check first 50
            val = r.get(col)
            if val is not None and val != "":
                try:
                    float(val)
                except (ValueError, TypeError):
                    coerce_failures.append(f"Row {i}: {col}={val!r}")

    if len(coerce_failures) > 5:
        logger.warning(f"Numeric coerce failures (>5): {coerce_failures[:5]} ...")

    logger.info(f"Schema validation PASSED: {len(records)} records, {len(actual_cols)} columns")

    return {
        "status": "passed",
        "record_count": n,
        "column_count": len(actual_cols),
        "null_violations": [],
        "coerce_failures": len(coerce_failures),
    }
