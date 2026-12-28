"""Default filesystem locations used by the CLI."""

from pathlib import Path

DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_STORE_DIR = Path("data/warehouse")
DEFAULT_DB_PATH = Path("data/warehouse.duckdb")
DEFAULT_CONTRACTS_DIR = Path("contracts")
DEFAULT_GOLD_SQL_DIR = Path("sql/gold")
DEFAULT_REPORTS_DIR = Path("data/reports/quality")
