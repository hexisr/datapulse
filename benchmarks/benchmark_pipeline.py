"""Reproducible DataPulse scale benchmark entry point.

Run from the repository root with ``PYTHONPATH=src`` (or from an editable
install). See ``docs/BENCHMARKS.md`` for methodology and committed results.

Example:
    python benchmarks/benchmark_pipeline.py --target-events 1000000 --days 30 \
        --seed 42 --workdir D:\\datapulse-bench --json-out benchmarks/results/1m.json
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow running this file directly from a source checkout without installation.
_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from datapulse.benchmarking import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
