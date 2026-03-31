"""
Gold Aggregator — Silver → Gold layer
Reads validated Silver records, applies business-level aggregations,
and writes Gold fact tables for commercial and financial modelling consumers.
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


def _group_by(records: List[Dict], keys: List[str]) -> Dict[tuple, List[Dict]]:
    """Group records by specified key columns."""
    groups: Dict[tuple, List[Dict]] = {}
    for r in records:
        group_key = tuple(r.get(k) for k in keys)
        groups.setdefault(group_key, []).append(r)
    return groups


def _safe_sum(values: List[Any]) -> Optional[float]:
    """Sum numeric values, ignoring nulls."""
    nums = [float(v) for v in values if v is not None]
    return sum(nums) if nums else None


def _safe_avg(values: List[Any]) -> Optional[float]:
    """Average of numeric values, ignoring nulls."""
    nums = [float(v) for v in values if v is not None]
    return sum(nums) / len(nums) if nums else None


class GoldAggregator:
    """Produces Gold fact tables from Silver validated data."""

    def __init__(self, output_root: str = "data/gold"):
        self.output_root = Path(output_root)

    def _load_silver(self, silver_path: Path) -> List[Dict]:
        with open(silver_path) as f:
            payload = json.load(f)
        return payload.get("records", [])

    def _aggregate_interconnector_flows(self, records: List[Dict]) -> List[Dict]:
        """
        Gold aggregation: daily interconnector flow summary by interconnector_id.
        Output: interconnector_id, date, total_flow_mwh, avg_capacity_mw, direction_count
        """
        gold_rows = []
        groups = _group_by(records, ["interconnector_id", "direction"])

        for (ic_id, direction), rows in groups.items():
            # Extract date from timestamp
            dates = set()
            for r in rows:
                ts = r.get("timestamp", "")
                if ts:
                    dates.add(str(ts)[:10])  # YYYY-MM-DD

            flows = [r.get("flow_mw") for r in rows]
            capacities = [r.get("capacity_mw") for r in rows]

            for date in dates:
                gold_rows.append({
                    "interconnector_id": ic_id,
                    "settlement_date": date,
                    "direction": direction,
                    "total_flow_mwh": _safe_sum(flows),
                    "avg_capacity_mw": _safe_avg(capacities),
                    "record_count": len(rows),
                })

        return gold_rows

    def _aggregate_market_prices(self, records: List[Dict]) -> List[Dict]:
        """
        Gold aggregation: daily market price summary by zone_id.
        Output: settlement_date, zone_id, avg_price_gbp_mwh, total_volume_mwh, min_price, max_price
        """
        gold_rows = []
        groups = _group_by(records, ["settlement_date", "zone_id"])

        for (date, zone), rows in groups.items():
            prices = [r.get("price_gbp_mwh") for r in rows]
            volumes = [r.get("volume_mwh") for r in rows]

            gold_rows.append({
                "settlement_date": date,
                "zone_id": zone,
                "avg_price_gbp_mwh": _safe_avg(prices),
                "min_price_gbp_mwh": min((float(p) for p in prices if p is not None), default=None),
                "max_price_gbp_mwh": max((float(p) for p in prices if p is not None), default=None),
                "total_volume_mwh": _safe_sum(volumes),
                "settlement_period_count": len(rows),
            })

        return gold_rows

    def _write_gold(self, rows: List[Dict], source_name: str, silver_count: int) -> Path:
        ts = datetime.now(tz=timezone.utc)
        partition = ts.strftime("year=%Y/month=%m/day=%d")
        out_dir = self.output_root / source_name / partition
        out_dir.mkdir(parents=True, exist_ok=True)

        filename = f"{source_name}_gold_{ts.strftime('%Y%m%dT%H%M%S')}Z.json"
        out_path = out_dir / filename

        payload = {
            "_meta": {
                "source": source_name,
                "layer": "gold",
                "processed_ts": ts.isoformat(),
                "silver_input_count": silver_count,
                "gold_output_count": len(rows),
            },
            "records": rows
        }

        with open(out_path, "w") as f:
            json.dump(payload, f, indent=2, default=str)

        logger.info(f"Gold write: {out_path} ({len(rows)} aggregate rows from {silver_count} silver records)")
        return out_path

    def aggregate(self, silver_path: Path, source_name: str) -> Dict:
        """Run Silver → Gold aggregation for a given source."""
        logger.info(f"Gold aggregation start: {source_name} from {silver_path}")
        records = self._load_silver(silver_path)
        silver_count = len(records)

        if source_name == "interconnectors_live":
            gold_rows = self._aggregate_interconnector_flows(records)
        elif source_name == "market_prices":
            gold_rows = self._aggregate_market_prices(records)
        else:
            # Generic passthrough for unknown sources
            logger.warning(f"No aggregation logic for source '{source_name}' — writing Silver records to Gold as-is.")
            gold_rows = records

        # Reconciliation gate: Gold output should always be ≥ 1 row
        if not gold_rows:
            raise ValueError(f"GATE FAIL — Gold aggregation produced 0 rows from {silver_count} Silver records")

        out_path = self._write_gold(gold_rows, source_name, silver_count)

        # Row-count reconciliation log (Gold rows ≤ Silver rows by design — aggregation reduces)
        reduction_pct = (1 - len(gold_rows) / silver_count) * 100 if silver_count > 0 else 0
        logger.info(f"Gold reconciliation: {silver_count} silver → {len(gold_rows)} gold rows ({reduction_pct:.1f}% reduction — expected for aggregation)")

        return {
            "status": "success",
            "source": source_name,
            "silver_count": silver_count,
            "gold_count": len(gold_rows),
            "gold_path": str(out_path),
        }
