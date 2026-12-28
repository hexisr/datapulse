"""Pydantic models for quality contracts and evaluation results."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CheckType = Literal[
    "not_null",
    "unique",
    "accepted_values",
    "range",
    "referential_integrity",
    "required_when",
    "custom",
    "min_rows",
]
Severity = Literal["error", "warn"]

_IDENTIFIER = r"^[A-Za-z_][A-Za-z0-9_]*$"
_RELATION = r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"
_NAME = r"^[a-z][a-z0-9_]*$"


class Check(BaseModel):
    """One declarative quality rule.

    Built-in rules qualify columns with the outer row alias ``src``. Custom
    expressions must also use ``src``, e.g. ``src."paid_at" < src."created_at"``.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    type: CheckType
    severity: Severity = "error"
    description: str | None = None
    column: str | None = None
    columns: list[str] | None = None
    values: list[Any] | None = None
    min: float | None = None
    max: float | None = None
    references: str | None = None
    condition: str | None = None

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        if not re.match(_NAME, value):
            raise ValueError("check name must match ^[a-z][a-z0-9_]*$")
        return value

    @field_validator("column")
    @classmethod
    def _check_column(cls, value: str | None) -> str | None:
        if value is not None and not re.match(_IDENTIFIER, value):
            raise ValueError(f"invalid column name: {value!r}")
        return value

    @field_validator("columns")
    @classmethod
    def _check_columns(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if not value:
            raise ValueError("columns must not be empty for unique checks")
        if len(set(value)) != len(value):
            raise ValueError("columns must not contain duplicates")
        for column in value:
            if not re.match(_IDENTIFIER, column):
                raise ValueError(f"invalid column name: {column!r}")
        return value

    @field_validator("references")
    @classmethod
    def _check_references(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parts = value.split(".")
        if len(parts) not in (2, 3) or not re.match(_IDENTIFIER, parts[-1]):
            raise ValueError(
                "references must look like table.column or schema.table.column"
            )
        if not re.match(_RELATION, ".".join(parts[:-1])):
            raise ValueError(f"invalid reference relation: {value!r}")
        return value

    @model_validator(mode="after")
    def _validate_for_type(self) -> Check:
        needs_column = {
            "not_null",
            "accepted_values",
            "range",
            "referential_integrity",
            "required_when",
        }
        if self.type in needs_column and not self.column:
            raise ValueError(f"{self.type} requires 'column'")
        if self.type == "unique" and not self.columns:
            raise ValueError("unique requires 'columns'")
        if self.type == "accepted_values" and not self.values:
            raise ValueError("accepted_values requires a non-empty 'values' list")
        if self.type == "range" and self.min is None and self.max is None:
            raise ValueError("range requires at least one of 'min' or 'max'")
        if self.type == "referential_integrity" and not self.references:
            raise ValueError("referential_integrity requires 'references'")
        if self.type in {"required_when", "custom"} and not self.condition:
            raise ValueError(f"{self.type} requires 'condition'")
        if self.type == "min_rows":
            if self.min is None or self.min < 0:
                raise ValueError("min_rows requires a non-negative 'min'")
        if self.type == "range" and self.min is not None and self.max is not None:
            if self.min > self.max:
                raise ValueError("range min must not exceed max")
        return self


class Contract(BaseModel):
    """A set of checks for one relation, loaded from a YAML file."""

    model_config = ConfigDict(extra="forbid")

    version: int = 1
    dataset: str
    description: str | None = None
    checks: list[Check]

    @field_validator("version")
    @classmethod
    def _check_version(cls, value: int) -> int:
        if value != 1:
            raise ValueError("only contract version 1 is supported")
        return value

    @field_validator("dataset")
    @classmethod
    def _check_dataset(cls, value: str) -> str:
        if not re.match(_RELATION, value):
            raise ValueError(f"invalid dataset relation: {value!r}")
        return value

    @model_validator(mode="after")
    def _unique_names(self) -> Contract:
        names = [check.name for check in self.checks]
        if len(set(names)) != len(names):
            raise ValueError("check names must be unique within a contract")
        return self


class CheckResult(BaseModel):
    name: str
    type: str
    severity: Severity
    status: Literal["pass", "fail"]
    failed_rows: int | None = None
    total_rows: int = 0
    samples: list[dict[str, Any]] = Field(default_factory=list)
    error: str | None = None
    message: str | None = None
    description: str | None = None


class ContractResult(BaseModel):
    dataset: str
    description: str | None = None
    status: Literal["pass", "fail"]
    total_rows: int = 0
    error: str | None = None
    checks: list[CheckResult] = Field(default_factory=list)


class QualityReport(BaseModel):
    status: Literal["pass", "fail"]
    generated_at: str
    contracts_dir: str | None = None
    datasets: list[ContractResult] = Field(default_factory=list)
