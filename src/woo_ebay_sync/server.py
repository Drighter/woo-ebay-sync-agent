"""FastAPI webhook receiver, operations API, and scheduled reconciliation runner."""

from __future__ import annotations

import asyncio
import hmac
import json
import xml.etree.ElementTree as ET
from contextlib import asynccontextmanager, suppress
from typing import Any, Literal

import structlog
from fastapi import FastAPI, Header, HTTPException, Query, Request, status
from pydantic import BaseModel

from woo_ebay_sync.clients.ebay import EbayClient, compute_ebay_challenge_response
from woo_ebay_sync.clients.woocommerce import (
    WooCommerceClient,
    verify_woocommerce_webhook_signature,
)
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.sync_service import SyncService
from woo_ebay_sync.logging_config import configure_logging
from woo_ebay_sync.state_store import StateStoreProtocol, create_state_store

logger = structlog.get_logger(__name__)


class TriggerSyncRequest(BaseModel):
    mode: Literal["full", "inventory", "catalog"] = "full"
    trigger_source: Literal["scheduler", "manual"] = "scheduler"
    dry_run: bool | None = None


class TargetedSkuSyncRequest(BaseModel):
    sku: str
    ebay_item_id: str | None = None
    dry_run: bool | None = None


def _require_admin_key(settings: Settings, api_key: str | None) -> None:
    if not settings.admin_api_key:
        return
    if not api_key or not hmac.compare_digest(api_key, settings.admin_api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing X-API-Key header",
        )


def _parse_ebay_notification_payload(
    raw_body: bytes, content_type: str
) -> tuple[str, str, list[dict[str, Any]]]:
    """Parse either JSON Commerce Notification or XML Trading Platform Notification.

    Returns: (notification_kind, event_id, line_items)
    """
    text = raw_body.decode("utf-8", errors="replace").strip()
    if not text:
        return "empty", "", []

    # XML Trading API Platform Notification (SOAP or raw XML)
    if "xml" in content_type.lower() or text.startswith("<"):
        root = ET.fromstring(text)
        # Strip namespaces for resilient lookup across SOAP/Trading wrappers
        def _find_text(tag_suffix: str, node: ET.Element = root) -> str:
            for elem in node.iter():
                if elem.tag.endswith(tag_suffix) and elem.text:
                    return elem.text.strip()
            return ""

        event_name = _find_text("NotificationEventName") or "TradingNotification"
        if event_name not in ("FixedPriceTransaction", "ItemSold", "EndOfAuction"):
            return event_name, _find_text("CorrelationID"), []

        tx_id = _find_text("TransactionID") or _find_text("OrderID") or _find_text("CorrelationID")
        item_id = _find_text("ItemID")
        sku = _find_text("Variation/SKU") or _find_text("SKU")
        qty_str = _find_text("QuantityPurchased") or "1"
        try:
            qty = max(1, int(qty_str))
        except ValueError:
            qty = 1

        if not (item_id or sku):
            return event_name, tx_id, []
        return (
            "order_sale",
            tx_id or f"{item_id}:{sku}",
            [{"ebay_item_id": item_id, "sku": sku, "quantity": qty}],
        )

    # JSON Commerce Notification API payload
    data = json.loads(text)
    metadata = data.get("metadata") or {}
    topic = str(metadata.get("topic") or data.get("topic") or "")
    notification = data.get("notification") or data

    if "ACCOUNT_DELETION" in topic.upper():
        return "account_deletion", str(notification.get("notificationId") or ""), []

    event_id = str(
        notification.get("notificationId")
        or notification.get("orderId")
        or (notification.get("data") or {}).get("orderId")
        or ""
    )
    order_data = notification.get("data") if isinstance(notification.get("data"), dict) else notification
    raw_lines = (
        order_data.get("lineItems")
        or order_data.get("line_items")
        or []
    )
    items: list[dict[str, Any]] = []
    for line in raw_lines:
        items.append(
            {
                "ebay_item_id": str(line.get("legacyItemId") or line.get("ebay_item_id") or ""),
                "sku": str(line.get("sku") or ""),
                "quantity": int(line.get("quantity") or 0),
            }
        )
    if items:
        return "order_sale", event_id, items
    return topic or "unknown", event_id, []


def create_app(
    *,
    settings: Settings | None = None,
    sync_service: SyncService | None = None,
    store: StateStoreProtocol | None = None,
    enable_scheduler: bool | None = None,
) -> FastAPI:
    """Create configured FastAPI application for the Woo-eBay sync agent."""
    cfg = settings or Settings()
    configure_logging(cfg.log_level, cfg.log_format)
    scheduler_enabled = cfg.enable_scheduler if enable_scheduler is None else enable_scheduler

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state_store = store or create_state_store(cfg)
        owns_clients = sync_service is None
        woo_client: WooCommerceClient | None = None
        ebay_client: EbayClient | None = None

        if sync_service is not None:
            service = sync_service
        else:
            woo_client = WooCommerceClient(cfg)
            ebay_client = EbayClient(cfg)
            service = SyncService(cfg, state_store, woo_client, ebay_client)

        app.state.settings = cfg
        app.state.store = state_store
        app.state.sync_service = service

        scheduler_task: asyncio.Task[None] | None = None
        if scheduler_enabled:
            async def _reconcile_loop() -> None:
                logger.info(
                    "scheduler_started",
                    interval_seconds=cfg.sync_interval_seconds,
                    dry_run=cfg.dry_run,
                )
                while True:
                    try:
                        missing = cfg.validate_remote_credentials()
                        if missing:
                            logger.warning(
                                "scheduler_skipped_missing_credentials",
                                missing=missing,
                            )
                        else:
                            await service.run_sync(mode="full")
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.exception("scheduler_iteration_error", error=str(exc))
                    await asyncio.sleep(cfg.sync_interval_seconds)

            scheduler_task = asyncio.create_task(_reconcile_loop())

        try:
            yield
        finally:
            if scheduler_task is not None:
                scheduler_task.cancel()
                with suppress(asyncio.CancelledError):
                    await scheduler_task
            if owns_clients:
                if woo_client is not None:
                    await woo_client.aclose()
                if ebay_client is not None:
                    await ebay_client.aclose()

    app = FastAPI(
        title="Woo-eBay WooCommerce <-> eBay Sync Agent",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "dry_run": app.state.settings.dry_run,
            "mapped_skus": app.state.store.count_mappings(),
        }

    @app.get("/status")
    async def get_status(
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> dict[str, Any]:
        _require_admin_key(app.state.settings, x_api_key)
        return {
            "dry_run": app.state.settings.dry_run,
            "ebay_read_only": app.state.settings.ebay_read_only,
            "enable_catalog_sync": app.state.settings.enable_catalog_sync,
            "enable_inventory_sync": app.state.settings.enable_inventory_sync,
            "mapped_skus": app.state.store.count_mappings(),
            "latest_run": app.state.store.get_latest_sync_run(),
            "recent_events": app.state.store.list_recent_events(limit=20),
        }

    @app.get("/audit")
    async def get_audit_log(
        limit: int = Query(default=100, ge=1, le=500),
        event_type: str | None = Query(default=None),
        include_held: bool = Query(default=False),
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> dict[str, Any]:
        """Return persistent audit trail of changes made by the sync agent."""
        _require_admin_key(app.state.settings, x_api_key)
        raw_events = app.state.store.list_recent_events(limit=max(limit * 3, 200))
        filtered: list[dict[str, Any]] = []
        for ev in raw_events:
            ev_type = str(ev.get("event_type") or "")
            if not include_held and ev_type == "potential_duplicate_held":
                continue
            if event_type and ev_type != event_type:
                continue
            filtered.append(ev)
            if len(filtered) >= limit:
                break
        return {
            "count": len(filtered),
            "dry_run": app.state.settings.dry_run,
            "ebay_read_only": app.state.settings.ebay_read_only,
            "events": filtered,
        }

    @app.post("/sync/trigger")
    async def trigger_sync(
        body: TriggerSyncRequest | None = None,
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> dict[str, Any]:
        _require_admin_key(app.state.settings, x_api_key)
        req = body or TriggerSyncRequest()
        summary = await app.state.sync_service.run_sync(
            mode=req.mode,
            dry_run=req.dry_run,
            trigger_source=req.trigger_source,
        )
        return summary.model_dump(mode="json")

    @app.post("/sync/sku")
    async def trigger_targeted_sku_sync(
        body: TargetedSkuSyncRequest,
        x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    ) -> dict[str, Any]:
        """Targeted single-SKU reconciliation without triggering a full catalog sync."""
        _require_admin_key(app.state.settings, x_api_key)
        return await app.state.sync_service.sync_targeted_sku(
            sku=body.sku,
            ebay_item_id=body.ebay_item_id,
            dry_run=body.dry_run,
            source="api_targeted",
        )

    @app.post("/webhooks/woocommerce/order")
    async def woo_order_webhook(
        request: Request,
        x_wc_webhook_signature: str | None = Header(default=None, alias="X-WC-Webhook-Signature"),
    ) -> dict[str, Any]:
        raw = await request.body()
        # WooCommerce sends a form-encoded `webhook_id=...` ping when creating a webhook
        if raw.startswith(b"webhook_id="):
            return {"status": "pong"}

        secret = app.state.settings.woo_webhook_secret
        if secret and not verify_woocommerce_webhook_signature(raw, x_wc_webhook_signature, secret):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid WooCommerce webhook signature",
            )

        payload = json.loads(raw.decode("utf-8"))
        return await app.state.sync_service.handle_woo_order_webhook(payload)

    @app.post("/webhooks/woocommerce/product")
    async def woo_product_webhook(
        request: Request,
        x_wc_webhook_signature: str | None = Header(default=None, alias="X-WC-Webhook-Signature"),
    ) -> dict[str, Any]:
        raw = await request.body()
        if raw.startswith(b"webhook_id="):
            return {"status": "pong"}

        secret = app.state.settings.woo_webhook_secret
        if secret and not verify_woocommerce_webhook_signature(raw, x_wc_webhook_signature, secret):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid WooCommerce webhook signature",
            )

        payload = json.loads(raw.decode("utf-8"))
        return await app.state.sync_service.handle_woo_product_webhook(payload)

    @app.get("/webhooks/ebay/notifications")
    async def ebay_notification_challenge(
        challenge_code: str = Query(..., description="eBay verification challenge code"),
    ) -> dict[str, str]:
        cfg_local: Settings = app.state.settings
        if not cfg_local.ebay_verification_token or not cfg_local.ebay_notification_endpoint:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="EBAY_VERIFICATION_TOKEN and EBAY_NOTIFICATION_ENDPOINT must be configured",
            )
        digest = compute_ebay_challenge_response(
            challenge_code,
            cfg_local.ebay_verification_token,
            cfg_local.ebay_notification_endpoint,
        )
        return {"challengeResponse": digest}

    @app.post("/webhooks/ebay/notifications")
    async def ebay_notification_receiver(request: Request) -> dict[str, Any]:
        raw = await request.body()
        content_type = request.headers.get("content-type", "")
        try:
            kind, event_id, line_items = _parse_ebay_notification_payload(raw, content_type)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Malformed eBay notification payload: {exc}",
            ) from exc

        if kind == "account_deletion":
            logger.info("ebay_account_deletion_acknowledged", event_id=event_id)
            return {"status": "acknowledged", "event_id": event_id}

        if kind == "order_sale" and line_items:
            return await app.state.sync_service.handle_ebay_order_notification(
                event_id=event_id or "unknown",
                line_items=line_items,
            )

        return {"status": "ignored", "kind": kind, "event_id": event_id}

    return app
