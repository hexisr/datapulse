"""Load and validate YAML data contracts."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import ValidationError

from datapulse.quality.models import Contract


class ContractLoadError(ValueError):
    """Raised when a contract file is unreadable or invalid."""


def load_contracts(contracts_dir: Path) -> list[Contract]:
    directory = Path(contracts_dir)
    if not directory.is_dir():
        raise ContractLoadError(f"contracts directory does not exist: {directory}")

    files = sorted(
        path
        for path in directory.iterdir()
        if path.is_file() and path.suffix.lower() in {".yaml", ".yml"}
    )
    if not files:
        raise ContractLoadError(f"no YAML contracts found in: {directory}")

    contracts: list[Contract] = []
    seen: set[str] = set()
    for path in files:
        try:
            raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as exc:
            raise ContractLoadError(f"{path.name}: invalid YAML: {exc}") from exc
        if not isinstance(raw, dict):
            raise ContractLoadError(f"{path.name}: top-level YAML must be a mapping")
        try:
            contract = Contract.model_validate(raw)
        except ValidationError as exc:
            raise ContractLoadError(f"{path.name}: {exc}") from exc
        if contract.dataset in seen:
            raise ContractLoadError(
                f"{path.name}: duplicate contract for dataset {contract.dataset!r}"
            )
        seen.add(contract.dataset)
        contracts.append(contract)
    return contracts
