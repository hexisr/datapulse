"""YAML-declared data contracts and a small DuckDB-backed quality engine."""

from datapulse.quality.engine import evaluate_contract, run_quality
from datapulse.quality.loader import ContractLoadError, load_contracts
from datapulse.quality.models import (
    Check,
    CheckResult,
    Contract,
    ContractResult,
    QualityReport,
)

__all__ = [
    "Check",
    "CheckResult",
    "Contract",
    "ContractLoadError",
    "ContractResult",
    "QualityReport",
    "evaluate_contract",
    "load_contracts",
    "run_quality",
]
