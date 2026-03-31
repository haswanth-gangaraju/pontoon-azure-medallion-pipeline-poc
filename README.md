# Azure Medallion Architecture Data Platform — Utilities Sector POC

A production-grade demonstration of Azure-native data engineering patterns for utility sector data platforms (ICDP-style). Implements the full Medallion Architecture (Bronze → Silver → Gold) with Azure Functions ingestion, ADF-style orchestration, and embedded data quality validation gates.

## Architecture Overview

```
External Sources (APIs / SFTP)
         │
         ▼
┌─────────────────────────────────────────────────────┐
│         BRONZE LAYER (Raw Landing)                  │
│  Azure Functions trigger → ADLS Gen2 /bronze/       │
│  Raw JSON/CSV files, partitioned by ingestion date  │
└─────────────────────────────────────────────────────┘
         │  (Schema validation gate)
         ▼
┌─────────────────────────────────────────────────────┐
│         SILVER LAYER (Validated & Cleaned)          │
│  Python validation → ADLS Gen2 /silver/             │
│  Deduplicated, null-checked, reconciled Parquet     │
└─────────────────────────────────────────────────────┘
         │  (Row-count reconciliation gate)
         ▼
┌─────────────────────────────────────────────────────┐
│         GOLD LAYER (Aggregated / Business-Ready)    │
│  ADF-orchestrated transforms → ADLS Gen2 /gold/     │
│  Fact tables for commercial & financial modelling   │
└─────────────────────────────────────────────────────┘
         │
         ▼
    Analytics / Reporting Consumers
```

## Tech Stack

| Component | Technology |
|---|---|
| Ingestion | Azure Functions (API + SFTP trigger) |
| Storage | Azure Data Lake Storage Gen2 (Bronze/Silver/Gold) |
| Orchestration | Azure Data Factory (ADF) pipeline simulation |
| Transformation | Python (pandas, pyarrow) |
| Data Quality | Custom validation gates (schema, null rate, row-count reconciliation) |
| CI/CD | Azure DevOps YAML pipeline |
| Observability | Application Insights structured logging |
| Testing | pytest |

## Project Structure

```
pontoon-azure-medallion-pipeline-poc/
├── ingestion/
│   ├── api_ingestor.py          # REST API ingestion (Azure Functions trigger)
│   ├── sftp_ingestor.py         # SFTP ingestion handler
│   └── landing_config.py        # Source configs (endpoints, schemas)
├── pipeline/
│   ├── bronze_loader.py         # Raw → Bronze layer writer
│   ├── silver_transformer.py    # Bronze → Silver: validate, clean, deduplicate
│   └── gold_aggregator.py       # Silver → Gold: business-ready aggregations
├── quality/
│   ├── schema_validator.py      # Column presence, types, constraints
│   ├── reconciliation.py        # Row-count and checksum reconciliation
│   └── profiler.py              # Null rate, distribution, freshness checks
├── tests/
│   ├── test_silver_transformer.py
│   ├── test_reconciliation.py
│   └── test_schema_validator.py
├── azure-pipelines.yml          # CI/CD pipeline definition
├── requirements.txt
└── README.md
```

## Key Patterns Demonstrated

### 1. API Ingestion with Retry Logic
```python
# ingestion/api_ingestor.py
# Handles authentication, retry on 429/503, schema drift detection
```

### 2. Medallion Layer Transitions with Quality Gates
Each layer transition enforces validation before proceeding:
- **Bronze → Silver:** Schema validation (column presence, type coercion, null rate < 5%)
- **Silver → Gold:** Row-count reconciliation (±0.1% tolerance), checksum verification

### 3. CI/CD Pipeline
All pipeline components deploy via Azure DevOps YAML — unit tests run on every PR, integration tests gate production deployment.

## Running the POC

```bash
pip install -r requirements.txt

# Run Bronze ingestion simulation
python -m ingestion.api_ingestor --config ingestion/landing_config.py --layer bronze

# Run Silver transformation
python -m pipeline.silver_transformer --source-path data/bronze/ --output-path data/silver/

# Run Gold aggregation
python -m pipeline.gold_aggregator --source-path data/silver/ --output-path data/gold/

# Run tests
pytest tests/ -v
```

## Data Quality Gates

```
Bronze → Silver Gate:
  ✓ Schema: all required columns present
  ✓ Types: numeric columns coercible
  ✓ Null rate: <5% on key columns
  ✓ Row count: >0 records ingested

Silver → Gold Gate:
  ✓ Reconciliation: source rows match silver rows (±0.1%)
  ✓ Checksum: row-level hash comparison
  ✓ Freshness: max(ingestion_ts) within 1h of trigger
```

## Relevance to Utility Sector Data Platforms

This POC mirrors the architecture patterns required for Interconnectors Data Platform (ICDP) modernisation:
- SFTP ingestion covers metering/settlement file delivery from National Grid and third-party providers
- Medallion layers separate raw market data from validated settlement figures from aggregated commercial KPIs
- Data validation and reconciliation gates enforce the auditability standards required for commercial and financial modelling consumers
