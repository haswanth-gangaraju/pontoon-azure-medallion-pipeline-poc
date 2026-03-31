"""
API Ingestor — Azure Functions trigger simulation
Handles REST API ingestion with authentication, retry logic, and schema drift detection.
Writes raw data to Bronze layer (ADLS Gen2 / local bronze/ path).
"""

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger(__name__)


class APIIngestor:
    """Ingests data from a REST API endpoint into the Bronze layer."""

    def __init__(self, config: Dict[str, Any], output_root: str = "data/bronze"):
        self.endpoint = config["endpoint"]
        self.headers = config.get("headers", {})
        self.auth_token = config.get("auth_token")
        self.max_retries = config.get("max_retries", 3)
        self.retry_delay_s = config.get("retry_delay_s", 5)
        self.expected_columns = config.get("expected_columns", [])
        self.source_name = config["source_name"]
        self.output_root = Path(output_root)

    def _build_headers(self) -> Dict[str, str]:
        headers = dict(self.headers)
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        headers["Accept"] = "application/json"
        return headers

    def _fetch_with_retry(self, params: Optional[Dict] = None) -> Any:
        """Fetch from API with exponential backoff on 429/503."""
        headers = self._build_headers()
        last_error = None

        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(f"API fetch attempt {attempt}/{self.max_retries}: {self.endpoint}")
                response = requests.get(
                    self.endpoint,
                    headers=headers,
                    params=params,
                    timeout=30
                )

                if response.status_code in (429, 503):
                    wait = self.retry_delay_s * (2 ** (attempt - 1))
                    logger.warning(f"Rate limited ({response.status_code}). Waiting {wait}s before retry.")
                    time.sleep(wait)
                    continue

                response.raise_for_status()
                return response.json()

            except requests.exceptions.RequestException as e:
                last_error = e
                if attempt < self.max_retries:
                    time.sleep(self.retry_delay_s)
                    continue

        raise RuntimeError(f"API fetch failed after {self.max_retries} attempts: {last_error}")

    def _detect_schema_drift(self, records: list) -> None:
        """Warn if expected columns are absent in the response."""
        if not records or not self.expected_columns:
            return

        actual_columns = set(records[0].keys())
        expected = set(self.expected_columns)
        missing = expected - actual_columns
        new_cols = actual_columns - expected

        if missing:
            logger.warning(f"SCHEMA DRIFT: Missing expected columns: {missing}")
        if new_cols:
            logger.info(f"New columns detected (not in schema definition): {new_cols}")

    def _write_bronze(self, records: list) -> Path:
        """Write raw records to Bronze layer, partitioned by ingestion date."""
        ingestion_ts = datetime.now(tz=timezone.utc)
        partition = ingestion_ts.strftime("year=%Y/month=%m/day=%d")
        out_dir = self.output_root / self.source_name / partition
        out_dir.mkdir(parents=True, exist_ok=True)

        filename = f"{self.source_name}_{ingestion_ts.strftime('%Y%m%dT%H%M%S')}Z.json"
        out_path = out_dir / filename

        payload = {
            "_meta": {
                "source": self.source_name,
                "ingestion_ts": ingestion_ts.isoformat(),
                "record_count": len(records),
                "endpoint": self.endpoint,
            },
            "records": records
        }

        with open(out_path, "w") as f:
            json.dump(payload, f, indent=2, default=str)

        logger.info(f"Bronze write: {out_path} ({len(records)} records)")
        return out_path

    def run(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Execute ingestion: fetch → drift check → Bronze write."""
        logger.info(f"Starting API ingestion: source={self.source_name}")

        data = self._fetch_with_retry(params=params)

        # Normalise to list of records
        if isinstance(data, list):
            records = data
        elif isinstance(data, dict) and "data" in data:
            records = data["data"]
        else:
            records = [data]

        logger.info(f"Fetched {len(records)} records from {self.source_name}")
        self._detect_schema_drift(records)

        out_path = self._write_bronze(records)

        return {
            "status": "success",
            "source": self.source_name,
            "record_count": len(records),
            "bronze_path": str(out_path),
        }
