"""
SFTP Ingestor — handles settlement file delivery from external providers.
Connects to SFTP, downloads new files, and writes to Bronze layer.
"""

import hashlib
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)


class SFTPIngestor:
    """Simulates SFTP-based ingestion for utility settlement files."""

    def __init__(self, config: Dict, output_root: str = "data/bronze"):
        self.host = config["host"]
        self.port = config.get("port", 22)
        self.username = config["username"]
        self.remote_path = config["remote_path"]
        self.file_pattern = config.get("file_pattern", "*.csv")
        self.source_name = config["source_name"]
        self.output_root = Path(output_root)
        self._processed_checksums: set = set()

    def _compute_checksum(self, content: bytes) -> str:
        return hashlib.md5(content).hexdigest()

    def _is_already_processed(self, checksum: str) -> bool:
        """Idempotency guard — skip files already ingested this run."""
        return checksum in self._processed_checksums

    def _write_bronze(self, filename: str, content: bytes) -> Path:
        ingestion_ts = datetime.now(tz=timezone.utc)
        partition = ingestion_ts.strftime("year=%Y/month=%m/day=%d")
        out_dir = self.output_root / self.source_name / partition
        out_dir.mkdir(parents=True, exist_ok=True)

        safe_name = Path(filename).stem + f"_{ingestion_ts.strftime('%H%M%S')}Z" + Path(filename).suffix
        out_path = out_dir / safe_name

        out_path.write_bytes(content)

        checksum = self._compute_checksum(content)
        self._processed_checksums.add(checksum)

        logger.info(f"SFTP Bronze write: {out_path} (checksum={checksum[:8]}...)")
        return out_path

    def run(self, local_files: Optional[List[Path]] = None) -> Dict:
        """
        Execute SFTP ingestion.
        In test/local mode, accepts local_files list to simulate SFTP download.
        """
        ingested = []

        if local_files:
            # Local simulation mode (for testing without live SFTP)
            for file_path in local_files:
                if not file_path.exists():
                    logger.warning(f"Simulated SFTP file not found: {file_path}")
                    continue

                content = file_path.read_bytes()
                checksum = self._compute_checksum(content)

                if self._is_already_processed(checksum):
                    logger.info(f"Skipping already-processed file: {file_path.name}")
                    continue

                out_path = self._write_bronze(file_path.name, content)
                ingested.append({"filename": file_path.name, "bronze_path": str(out_path)})
        else:
            # Real SFTP mode — paramiko would be used here
            logger.info(f"SFTP connect: {self.host}:{self.port} as {self.username}")
            logger.info(f"Would download files matching '{self.file_pattern}' from {self.remote_path}")
            logger.warning("Live SFTP connection not available in POC — use local_files for simulation.")

        return {
            "status": "success",
            "source": self.source_name,
            "files_ingested": len(ingested),
            "details": ingested,
        }
