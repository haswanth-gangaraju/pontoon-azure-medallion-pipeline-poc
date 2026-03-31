"""
Silver Transformer — Bronze → Silver layer
Reads raw Bronze records, applies validation, deduplication, and type coercion,
then writes clean Parquet to Silver layer.
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


class SilverTransformer:
    """Transforms Bronze raw data to Silver validated/cleaned layer."""

    def __init__(self, schema_config: Dict, output_root: str = "data/silver"):
        self.required_columns = schema_config.get("required_columns", [])
        self.nullable_columns = schema_config.get("nullable_columns", [])
        self.numeric_columns = schema_config.get("numeric_columns", [])
        self.max_null_rate = schema_config.get("max_null_rate", 0.05)
        self.output_root = Path(output_root)

    def _load_bronze_records(self, bronze_path: Path) -> Tuple[List[Dict], Dict]:
        """Load records from Bronze JSON file, return (records, meta)."""
        with open(bronze_path) as f:
            payload = json.load(f)
        return payload.get("records", []), payload.get("_meta", {})

    def _validate_schema(self, records: List[Dict]) -> List[str]:
        """Check that required columns are present. Returns list of errors."""
        errors = []
        if not records:
            return ["No records to validate"]

        first = records[0]
        for col in self.required_columns:
            if col not in first:
                errors.append(f"Missing required column: {col}")
        return errors

    def _check_null_rates(self, records: List[Dict]) -> Dict[str, float]:
        """Compute null rate per column. Returns {col: null_rate}."""
        n = len(records)
        if n == 0:
            return {}

        null_rates = {}
        all_cols = list(records[0].keys()) if records else []
        for col in all_cols:
            nulls = sum(1 for r in records if r.get(col) is None or r.get(col) == "")
            null_rates[col] = nulls / n
        return null_rates

    def _coerce_numerics(self, records: List[Dict]) -> Tuple[List[Dict], int]:
        """Attempt numeric coercion on configured columns. Returns (cleaned_records, coerce_failures)."""
        cleaned = []
        failures = 0
        for record in records:
            row = dict(record)
            for col in self.numeric_columns:
                val = row.get(col)
                if val is not None and val != "":
                    try:
                        row[col] = float(val)
                    except (ValueError, TypeError):
                        row[col] = None
                        failures += 1
            cleaned.append(row)
        return cleaned, failures

    def _deduplicate(self, records: List[Dict], key_cols: Optional[List[str]] = None) -> Tuple[List[Dict], int]:
        """Remove duplicate records based on key columns (or all columns if not specified)."""
        if not key_cols:
            seen = set()
            deduped = []
            dupes = 0
            for r in records:
                fingerprint = json.dumps(r, sort_keys=True, default=str)
                if fingerprint in seen:
                    dupes += 1
                else:
                    seen.add(fingerprint)
                    deduped.append(r)
            return deduped, dupes
        else:
            seen_keys = set()
            deduped = []
            dupes = 0
            for r in records:
                key = tuple(r.get(k) for k in key_cols)
                if key in seen_keys:
                    dupes += 1
                else:
                    seen_keys.add(key)
                    deduped.append(r)
            return deduped, dupes

    def _write_silver(self, records: List[Dict], source_name: str, bronze_meta: Dict) -> Path:
        """Write validated records to Silver layer as JSON (Parquet would be used in production)."""
        ts = datetime.now(tz=timezone.utc)
        partition = ts.strftime("year=%Y/month=%m/day=%d")
        out_dir = self.output_root / source_name / partition
        out_dir.mkdir(parents=True, exist_ok=True)

        filename = f"{source_name}_silver_{ts.strftime('%Y%m%dT%H%M%S')}Z.json"
        out_path = out_dir / filename

        silver_payload = {
            "_meta": {
                "source": source_name,
                "layer": "silver",
                "processed_ts": ts.isoformat(),
                "record_count": len(records),
                "bronze_source": bronze_meta.get("ingestion_ts"),
            },
            "records": records
        }

        with open(out_path, "w") as f:
            json.dump(silver_payload, f, indent=2, default=str)

        logger.info(f"Silver write: {out_path} ({len(records)} records)")
        return out_path

    def transform(self, bronze_path: Path, source_name: str, dedup_keys: Optional[List[str]] = None) -> Dict:
        """
        Full Bronze → Silver transformation:
        1. Load Bronze records
        2. Schema validation
        3. Null rate checks
        4. Numeric coercion
        5. Deduplication
        6. Write Silver
        """
        logger.info(f"Silver transform start: {bronze_path}")
        records, bronze_meta = self._load_bronze_records(bronze_path)

        bronze_count = len(records)
        if bronze_count == 0:
            raise ValueError(f"Bronze file contains no records: {bronze_path}")

        # --- Schema validation ---
        schema_errors = self._validate_schema(records)
        if schema_errors:
            raise ValueError(f"GATE FAIL — Schema validation errors: {schema_errors}")
        logger.info("Schema validation: PASSED")

        # --- Null rate check ---
        null_rates = self._check_null_rates(records)
        for col in self.required_columns:
            rate = null_rates.get(col, 0.0)
            if rate > self.max_null_rate:
                raise ValueError(
                    f"GATE FAIL — Null rate for '{col}': {rate:.1%} > threshold {self.max_null_rate:.1%}"
                )
        logger.info(f"Null rate checks: PASSED (max={max(null_rates.values(), default=0):.1%})")

        # --- Numeric coercion ---
        records, coerce_failures = self._coerce_numerics(records)
        if coerce_failures > 0:
            logger.warning(f"Numeric coercion: {coerce_failures} values could not be coerced (set to null)")

        # --- Deduplication ---
        records, dupes_removed = self._deduplicate(records, key_cols=dedup_keys)
        if dupes_removed > 0:
            logger.info(f"Deduplication: removed {dupes_removed} duplicate records")

        silver_count = len(records)
        out_path = self._write_silver(records, source_name, bronze_meta)

        return {
            "status": "success",
            "source": source_name,
            "bronze_count": bronze_count,
            "silver_count": silver_count,
            "duplicates_removed": dupes_removed,
            "coerce_failures": coerce_failures,
            "silver_path": str(out_path),
        }
