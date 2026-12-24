"""Command-line interface for running Woo-eBay sync as a service or one-shot cron job."""

from __future__ import annotations

import asyncio
import csv
import json
from pathlib import Path
from typing import Annotated, Literal

import typer
import uvicorn

from woo_ebay_sync.clients.ebay import (
    EbayClient,
    build_ebay_oauth_authorize_url,
    exchange_authorization_code,
)
from woo_ebay_sync.clients.woocommerce import WooCommerceClient
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.mapping_import import import_mappings_from_csv
from woo_ebay_sync.engine.sync_service import SyncService
from woo_ebay_sync.logging_config import configure_logging
from woo_ebay_sync.server import create_app
from woo_ebay_sync.state_store import create_state_store

app = typer.Typer(
    name="woo-ebay-sync",
    help="Woo-eBay WooCommerce <-> eBay bidirectional inventory and catalog sync agent.",
    no_args_is_help=True,
)


@app.command()
def serve(
    host: str | None = typer.Option(None, help="Bind host (defaults to HOST env var)"),
    port: int | None = typer.Option(None, help="Bind port (defaults to PORT env var)"),
    dry_run: bool | None = typer.Option(
        None, "--dry-run/--live", help="Override DRY_RUN env var"
    ),
    scheduler: bool | None = typer.Option(
        None,
        "--scheduler/--no-scheduler",
        help="Override ENABLE_SCHEDULER env var (use --no-scheduler on scale-to-zero Cloud Run)",
    ),
) -> None:
    """Run the FastAPI webhook server and optional background reconciliation loop."""
    settings = Settings()
    if dry_run is not None:
        settings.dry_run = dry_run
    bind_host = host or settings.host
    bind_port = port or settings.port

    fastapi_app = create_app(settings=settings, enable_scheduler=scheduler)
    uvicorn.run(fastapi_app, host=bind_host, port=bind_port, log_level=settings.log_level.lower())


@app.command()
def sync(
    mode: Literal["full", "inventory", "catalog"] = typer.Option(
        "full", help="Sync mode: full, inventory, or catalog"
    ),
    dry_run: bool | None = typer.Option(
        None, "--dry-run/--live", help="Preview changes without mutating stores"
    ),
    as_json: bool = typer.Option(False, "--json", help="Print run summary as formatted JSON"),
) -> None:
    """Run a single synchronization pass and exit (ideal for cron or Cloud Run Jobs)."""
    settings = Settings()
    if dry_run is not None:
        settings.dry_run = dry_run
    configure_logging(settings.log_level, settings.log_format)

    missing = settings.validate_remote_credentials()
    if missing:
        typer.secho(
            f"Missing required environment variables: {', '.join(missing)}",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)

    async def _run() -> int:
        store = create_state_store(settings)
        async with WooCommerceClient(settings) as woo, EbayClient(settings) as ebay:
            service = SyncService(settings, store, woo, ebay)
            summary = await service.run_sync(
                mode=mode,
                dry_run=settings.dry_run,
                trigger_source="cli",
            )

        if as_json:
            typer.echo(summary.model_dump_json(indent=2))
        else:
            typer.echo(
                f"[{summary.status.upper()}] run={summary.run_id} mode={summary.mode} "
                f"dry_run={summary.dry_run} | eBay={summary.ebay_listings_fetched} "
                f"Woo={summary.woo_items_fetched} | Created={summary.products_created_in_woo} "
                f"(+{summary.variations_created_in_woo} vars) | DuplicatesHeld={summary.duplicates_held} | "
                f"StockUpdates(Woo={summary.woo_stock_updates}, eBay={summary.ebay_stock_updates}) "
                f"| Conflicts={summary.conflicts_logged} | Errors={len(summary.errors)}"
            )
            if summary.dry_run and summary.planned_actions:
                typer.echo("Planned actions:")
                for action in summary.planned_actions:
                    typer.echo(f"  - {json.dumps(action)}")
            if summary.errors:
                for err in summary.errors:
                    typer.secho(f"  ERROR: {err}", fg=typer.colors.RED, err=True)

        return 0 if summary.status == "completed" else 1

    raise typer.Exit(code=asyncio.run(_run()))


@app.command("sync-sku")
def sync_sku(
    sku: str = typer.Argument(..., help="Exact SKU to reconcile without running a full sync"),
    ebay_item_id: str | None = typer.Option(None, help="Optional eBay ItemID for Trading API lookup"),
    dry_run: bool | None = typer.Option(
        None, "--dry-run/--live", help="Preview changes without mutating stores"
    ),
) -> None:
    """Reconcile a single SKU immediately without scanning the full catalog."""
    settings = Settings()
    if dry_run is not None:
        settings.dry_run = dry_run
    configure_logging(settings.log_level, settings.log_format)

    missing = settings.validate_remote_credentials()
    if missing:
        typer.secho(
            f"Missing required environment variables: {', '.join(missing)}",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)

    async def _run() -> None:
        store = create_state_store(settings)
        async with WooCommerceClient(settings) as woo, EbayClient(settings) as ebay:
            service = SyncService(settings, store, woo, ebay)
            result = await service.sync_targeted_sku(
                sku=sku,
                ebay_item_id=ebay_item_id,
                dry_run=settings.dry_run,
                source="cli",
            )
        typer.echo(json.dumps(result, indent=2, default=str))

    asyncio.run(_run())


@app.command("import-mappings")
def import_mappings(
    csv_file: Annotated[
        Path,
        typer.Argument(exists=True, readable=True, help="Path to mapping CSV file"),
    ],
    dry_run: bool = typer.Option(
        False,
        "--dry-run/--live",
        help="Preview CSV rows without writing into the state backend",
    ),
) -> None:
    """Import approved WooCommerce <-> eBay mappings from CSV (no eBay SKUs required)."""
    settings = Settings()
    store = create_state_store(settings)
    result = import_mappings_from_csv(csv_file, store, dry_run=dry_run)
    typer.echo(
        f"CSV mapping import ({'DRY RUN' if dry_run else 'APPLIED'}): "
        f"total={result.total_rows} imported={result.imported} "
        f"skipped={result.skipped} errors={len(result.errors)}"
    )
    for err in result.errors:
        typer.secho(f"  ERROR: {err}", fg=typer.colors.RED, err=True)
    if result.errors:
        raise typer.Exit(code=1)


@app.command("init-db")
def init_db() -> None:
    """Initialize the configured state backend (SQLite schema or Firestore check)."""
    settings = Settings()
    store = create_state_store(settings)
    store.initialize()
    location = (
        f"Firestore ({settings.firestore_project_id or 'default'})"
        if settings.state_backend == "firestore"
        else str(settings.database_path)
    )
    typer.secho(f"State backend initialized: {location}", fg=typer.colors.GREEN)


@app.command()
def status(
    limit: int = typer.Option(10, help="Number of recent events to display"),
) -> None:
    """Inspect sync state, mapped SKU count, latest run, and recent events."""
    settings = Settings()
    store = create_state_store(settings)
    payload = {
        "state_backend": settings.state_backend,
        "database_path": str(settings.database_path) if settings.state_backend == "sqlite" else None,
        "dry_run_default": settings.dry_run,
        "ebay_read_only": settings.ebay_read_only,
        "enable_catalog_sync": settings.enable_catalog_sync,
        "enable_inventory_sync": settings.enable_inventory_sync,
        "mapped_skus": store.count_mappings(),
        "latest_run": store.get_latest_sync_run(),
        "recent_events": store.list_recent_events(limit=limit),
    }
    typer.echo(json.dumps(payload, indent=2, default=str))


@app.command("audit-log")
def audit_log(
    limit: int = typer.Option(100, help="Maximum number of change records to display/export"),
    include_held: bool = typer.Option(False, help="Include held duplicate guard notices"),
    event_type: str | None = typer.Option(None, help="Filter by exact event_type"),
    out: Annotated[
        Path | None,
        typer.Option("--out", help="Optional CSV file path to export changes"),
    ] = None,
) -> None:
    """Inspect or export the persistent audit log of all changes made by the agent."""
    settings = Settings()
    store = create_state_store(settings)
    raw_events = store.list_recent_events(limit=max(limit * 3, 200))
    events: list[dict[str, object]] = []
    for ev in raw_events:
        ev_type = str(ev.get("event_type") or "")
        if not include_held and ev_type == "potential_duplicate_held":
            continue
        if event_type and ev_type != event_type:
            continue
        events.append(ev)
        if len(events) >= limit:
            break

    if out is not None:
        fieldnames = [
            "created_at",
            "event_type",
            "source",
            "store",
            "action",
            "sku",
            "before_qty",
            "after_qty",
            "delta",
            "status",
            "woo_product_id",
            "woo_variation_id",
            "ebay_item_id",
            "details_json",
        ]
        with out.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for ev in events:
                details = ev.get("details") if isinstance(ev.get("details"), dict) else {}
                writer.writerow(
                    {
                        "created_at": ev.get("created_at") or "",
                        "event_type": ev.get("event_type") or "",
                        "source": ev.get("source") or "",
                        "store": details.get("store") or "",
                        "action": details.get("action") or "",
                        "sku": ev.get("sku") or "",
                        "before_qty": ev.get("before_qty") if ev.get("before_qty") is not None else "",
                        "after_qty": ev.get("after_qty") if ev.get("after_qty") is not None else "",
                        "delta": ev.get("delta") if ev.get("delta") is not None else "",
                        "status": ev.get("status") or "",
                        "woo_product_id": details.get("woo_product_id") or "",
                        "woo_variation_id": details.get("woo_variation_id") or "",
                        "ebay_item_id": details.get("ebay_item_id") or "",
                        "details_json": json.dumps(details, default=str),
                    }
                )
        typer.secho(f"Exported {len(events)} audit events to {out}", fg=typer.colors.GREEN)
        return

    typer.echo(json.dumps({"count": len(events), "events": events}, indent=2, default=str))


@app.command("ebay-auth")
def ebay_auth(
    ru_name: str = typer.Option(..., "--ru-name", help="eBay Redirect URL Name (RuName) from Developer Portal"),
    code: str | None = typer.Option(
        None,
        "--code",
        help="Authorization code or full callback URL returned after eBay seller sign-in",
    ),
    write_env: bool = typer.Option(
        False,
        "--write-env",
        help="Write the received EBAY_REFRESH_TOKEN directly into local .env (never commit .env!)",
    ),
) -> None:
    """Generate an eBay OAuth consent URL and exchange the callback code for EBAY_REFRESH_TOKEN."""
    settings = Settings()
    if not settings.ebay_client_id or "your-ebay" in settings.ebay_client_id.lower():
        typer.secho("Set EBAY_CLIENT_ID and EBAY_CLIENT_SECRET in .env first.", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)

    auth_url = build_ebay_oauth_authorize_url(
        client_id=settings.ebay_client_id,
        ru_name=ru_name,
        environment=settings.ebay_environment,
    )

    if not code:
        typer.secho("\nStep 1: Open this URL and sign in with the Woo-eBay eBay Seller account:\n", fg=typer.colors.CYAN)
        typer.echo(auth_url)
        typer.secho(
            "\nStep 2: After clicking 'I agree', copy the full redirect URL from your browser address bar.",
            fg=typer.colors.CYAN,
        )
        code = typer.prompt("Paste the redirect URL (or raw code) here")

    token_data = asyncio.run(
        exchange_authorization_code(settings, authorization_code=code, ru_name=ru_name)
    )
    refresh_token = str(token_data.get("refresh_token") or "")
    if not refresh_token:
        typer.secho("eBay did not return a refresh_token in the response.", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)

    days = int(token_data.get("refresh_token_expires_in", 0)) // 86400
    typer.secho(
        f"Successfully obtained eBay User Refresh Token (valid ~{days} days).",
        fg=typer.colors.GREEN,
    )

    if write_env:
        env_path = Path(".env")
        lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
        updated = False
        new_lines: list[str] = []
        for line in lines:
            if line.startswith("EBAY_REFRESH_TOKEN="):
                new_lines.append(f"EBAY_REFRESH_TOKEN={refresh_token}")
                updated = True
            else:
                new_lines.append(line)
        if not updated:
            new_lines.append(f"EBAY_REFRESH_TOKEN={refresh_token}")
        env_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
        typer.secho("Saved EBAY_REFRESH_TOKEN to local .env (keep .env out of git).", fg=typer.colors.GREEN)
    else:
        typer.echo("\nStore this in Google Secret Manager (or local .env) as EBAY_REFRESH_TOKEN:\n")
        typer.echo(refresh_token)


@app.command("verify-config")
def verify_config() -> None:
    """Validate configuration and check for missing WooCommerce / eBay credentials."""
    settings = Settings()
    missing = settings.validate_remote_credentials()
    typer.echo(f"WooCommerce URL:   {settings.woo_store_url}")
    typer.echo(f"eBay Environment:  {settings.ebay_environment} (mode={settings.ebay_api_mode})")
    typer.echo(f"State Backend:     {settings.state_backend}")
    typer.echo(f"In-App Scheduler:  {settings.enable_scheduler}")
    typer.echo(f"New Woo Status:    {settings.woo_new_product_status}")
    typer.echo(f"Dry Run Default:   {settings.dry_run}")
    if settings.state_backend == "sqlite":
        typer.echo(f"Database Path:     {settings.database_path}")
    if missing:
        typer.secho(f"Missing credentials: {', '.join(missing)}", fg=typer.colors.YELLOW)
        raise typer.Exit(code=1)
    typer.secho("All required API credentials are configured.", fg=typer.colors.GREEN)


if __name__ == "__main__":
    app()
