"""Optional Dagster local orchestration for DataPulse.

Requires the ``orchestration`` extra (``pip install -e ".[orchestration]"``).
Observable job/definitions live in :mod:`datapulse.orchestration.dagster_job`.
Attributes are imported lazily so importing this package does not require
Dagster to be installed.
"""

from __future__ import annotations

__all__ = [
    "DagsterPipelineOutcome",
    "PipelineSettings",
    "datapulse_job",
    "defs",
    "render_dagster_outcome",
    "run_dagster_pipeline",
]


def __getattr__(name: str) -> object:
    if name in __all__:
        from datapulse.orchestration import dagster_job

        return getattr(dagster_job, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
