from __future__ import annotations

import logging
from typing import Annotated

import typer

from ercot_ingest.config import load_registry
from ercot_ingest.models import SourceKind
from ercot_ingest.poller import Poller
from ercot_ingest.settings import Settings

app = typer.Typer(no_args_is_help=True, add_completion=False, help="ERCOT real-time ingest")


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


@app.command("list")
def list_datasets() -> None:
    """Show the dataset registry and which sources are configured."""
    settings = Settings()
    registry = load_registry(settings)
    typer.echo(
        f"{'id':28} {'emil':12} {'cadence':8} {'primary':10} {'enabled':8} description"
    )
    for dataset in registry.datasets:
        typer.echo(
            f"{dataset.id:28} {(dataset.emil or '-'):12} "
            f"{str(dataset.cadence_minutes) + 'm':8} {dataset.primary_source:10} "
            f"{str(dataset.enabled):8} {dataset.description}"
        )
    typer.echo("")
    typer.echo(
        "PubAPI credentials: "
        + ("present" if settings.has_pubapi_credentials() else "missing")
    )
    typer.echo(f"Source mode: {settings.source_mode}")
    typer.echo(f"Landing: {settings.resolve(settings.landing_uri)}")


@app.command()
def poll(
    dataset: Annotated[
        list[str] | None,
        typer.Option("--dataset", "-d", help="Dataset id. Repeatable. Default: all enabled."),
    ] = None,
    source: Annotated[
        SourceKind | None,
        typer.Option(help="Force a source instead of ERCOT_SOURCE_MODE."),
    ] = None,
    force: Annotated[bool, typer.Option(help="Write even if the payload hash is unchanged.")] = False,
    start: Annotated[str | None, typer.Option(help="Inclusive window start (ISO-8601).")] = None,
    end: Annotated[str | None, typer.Option(help="Exclusive window end (ISO-8601).")] = None,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
) -> None:
    """Fetch enabled datasets into the landing zone."""
    _configure_logging(verbose)
    settings = Settings()
    with Poller(settings) as worker:
        report = worker.poll(
            dataset,
            force=force,
            start=start,
            end=end,
            source_override=source,
        )
    for result in report.results:
        extra = result.landing_path or result.error or ""
        typer.echo(
            f"{result.dataset_id:28} {result.status:10} "
            f"source={result.source or '-':10} rows={result.records:<7} {extra}"
        )
    if report.failed:
        raise typer.Exit(code=1)


@app.command()
def backfill(
    dataset: Annotated[str, typer.Option("--dataset", "-d")],
    start: Annotated[str, typer.Option(help="Inclusive window start (ISO-8601 or YYYY-MM-DD).")],
    end: Annotated[str, typer.Option(help="Exclusive window end (ISO-8601 or YYYY-MM-DD).")],
    source: Annotated[SourceKind, typer.Option()] = SourceKind.PUBAPI,
    verbose: Annotated[bool, typer.Option("--verbose", "-v")] = False,
) -> None:
    """Historical pull for one PubAPI dataset. Writes new landing files; does not reset watermarks on skip."""
    _configure_logging(verbose)
    with Poller() as worker:
        report = worker.poll(
            [dataset],
            force=True,
            start=start,
            end=end,
            source_override=source,
        )
    for result in report.results:
        typer.echo(f"{result.dataset_id} {result.status} rows={result.records} {result.landing_path or result.error or ''}")
    if report.failed:
        raise typer.Exit(code=1)


@app.command()
def doctor() -> None:
    """Check credentials, registry, and landing paths."""
    settings = Settings()
    registry = load_registry(settings)
    landing = settings.resolve(settings.landing_uri)
    checkpoint = settings.resolve(settings.checkpoint_uri)
    typer.echo(f"repo           {settings.root}")
    typer.echo(f"datasets       {len(registry.datasets)} ({len(registry.enabled())} enabled)")
    typer.echo(f"landing        {landing}")
    typer.echo(f"checkpoints    {checkpoint}")
    typer.echo(f"source mode    {settings.source_mode}")
    typer.echo(
        "pubapi creds   "
        + ("ok" if settings.has_pubapi_credentials() else "missing — dashboard/replay only")
    )
    pubapi_ready = [d.id for d in registry.enabled() if d.pubapi]
    dash_ready = [d.id for d in registry.enabled() if d.dashboard]
    typer.echo(f"pubapi sets    {', '.join(pubapi_ready) or '-'}")
    typer.echo(f"dashboard sets {', '.join(dash_ready) or '-'}")
