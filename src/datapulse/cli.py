"""Command line entry point for DataPulse."""

from __future__ import annotations

import typer
from rich.console import Console

from datapulse import __version__

app = typer.Typer(
    name="datapulse",
    help="DataPulse: local-first e-commerce data pipeline and metrics platform.",
    no_args_is_help=True,
)
console = Console()


@app.callback()
def main() -> None:
    """Manage the DataPulse pipeline."""


@app.command()
def version() -> None:
    """Print the installed DataPulse version."""
    console.print(f"datapulse {__version__}")


if __name__ == "__main__":
    app()
