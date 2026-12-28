"""Command line entry point for DataPulse."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from datapulse import __version__
from datapulse.generate import GeneratorConfig, generate_dataset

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


@app.command()
def generate(
    out: Annotated[
        Path, typer.Option("--out", "-o", help="Directory for generated raw data.")
    ] = Path("data/raw"),
    days: Annotated[int, typer.Option(help="Number of landing days.")] = 7,
    sessions_per_day: Annotated[
        int, typer.Option(help="Simulated sessions per day.")
    ] = 2000,
    users: Annotated[int, typer.Option(help="Number of users to generate.")] = 2000,
    products: Annotated[int, typer.Option(help="Number of products to generate.")] = 300,
    seed: Annotated[int, typer.Option(help="Random seed for reproducible output.")] = 42,
    duplicate_rate: Annotated[
        float, typer.Option(help="Share of exact duplicate event/order rows.")
    ] = 0.01,
    late_rate: Annotated[
        float, typer.Option(help="Share of funnel events arriving late.")
    ] = 0.01,
    bad_rate: Annotated[
        float, typer.Option(help="Share of corrupted rows to inject.")
    ] = 0.002,
    end_date: Annotated[
        str | None, typer.Option("--end-date", help="Last landing day, YYYY-MM-DD.")
    ] = None,
) -> None:
    """Generate synthetic raw e-commerce data with known dirty-data cases."""
    try:
        parsed_end_date = date.fromisoformat(end_date) if end_date else date.today()
        config = GeneratorConfig(
            out_dir=out,
            days=days,
            sessions_per_day=sessions_per_day,
            users=users,
            products=products,
            seed=seed,
            duplicate_rate=duplicate_rate,
            late_rate=late_rate,
            bad_rate=bad_rate,
            end_date=parsed_end_date,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc

    manifest = generate_dataset(config)
    events = manifest["events"]
    orders = manifest["orders"]
    console.print(
        f"[bold green]Generated[/bold green] raw data at [cyan]{out}[/cyan] "
        f"for {manifest['start_date']} .. {manifest['end_date']}"
    )
    console.print(
        f"  dimensions: {manifest['dimensions']['users']} users, "
        f"{manifest['dimensions']['products']} products"
    )
    console.print(
        f"  events: {events['valid_events']} valid ({events['late_events']} late), "
        f"{events['duplicate_rows']} duplicate rows, {events['total_bad_rows']} bad rows"
    )
    console.print(
        f"  orders: {orders['clean_rows']} clean "
        f"({orders['paid_rows']} paid, {orders['cancelled_rows']} cancelled), "
        f"{orders['duplicate_rows']} duplicate rows, {orders['total_bad_rows']} bad rows"
    )
    console.print(f"  manifest: [cyan]{out / '_manifest.json'}[/cyan]")


if __name__ == "__main__":
    app()
