"""
Landing configuration for data sources.
Defines source endpoints, schemas, and SFTP connection parameters.
"""

# --- API sources ---
API_SOURCES = {
    "interconnectors_live": {
        "source_name": "interconnectors_live",
        "endpoint": "https://api.example-utility.com/v1/interconnectors",
        "auth_token": None,  # Set via environment variable in production
        "headers": {"X-API-Version": "2024-01"},
        "max_retries": 3,
        "retry_delay_s": 5,
        "expected_columns": [
            "interconnector_id",
            "timestamp",
            "flow_mw",
            "direction",
            "capacity_mw",
            "market_period",
        ],
    },
    "market_prices": {
        "source_name": "market_prices",
        "endpoint": "https://api.example-utility.com/v1/market/prices",
        "auth_token": None,
        "headers": {"X-API-Version": "2024-01"},
        "max_retries": 3,
        "retry_delay_s": 10,
        "expected_columns": [
            "settlement_period",
            "settlement_date",
            "price_gbp_mwh",
            "volume_mwh",
            "zone_id",
        ],
    },
}

# --- SFTP sources ---
SFTP_SOURCES = {
    "settlement_files": {
        "source_name": "settlement_files",
        "host": "sftp.example-utility.com",
        "port": 22,
        "username": "data_ingestion",
        "remote_path": "/outbound/settlement/",
        "file_pattern": "*.csv",
    },
    "metering_data": {
        "source_name": "metering_data",
        "host": "sftp.metering-provider.com",
        "port": 22,
        "username": "icdp_reader",
        "remote_path": "/metering/daily/",
        "file_pattern": "METER_*.csv",
    },
}

# --- Bronze schema definitions (used for drift detection) ---
BRONZE_SCHEMAS = {
    "interconnectors_live": {
        "required_columns": ["interconnector_id", "timestamp", "flow_mw", "direction"],
        "nullable_columns": ["capacity_mw", "market_period"],
        "numeric_columns": ["flow_mw", "capacity_mw"],
        "max_null_rate": 0.05,
    },
    "market_prices": {
        "required_columns": ["settlement_period", "settlement_date", "price_gbp_mwh"],
        "nullable_columns": ["volume_mwh", "zone_id"],
        "numeric_columns": ["price_gbp_mwh", "volume_mwh"],
        "max_null_rate": 0.02,
    },
}
