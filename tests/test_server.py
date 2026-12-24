"""HTTP endpoint tests for the FastAPI webhook and operations server."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from pathlib import Path

import httpx
import pytest

from tests.test_sync_service import FakeEbayClient, FakeWooClient
from woo_ebay_sync.clients.ebay import compute_ebay_challenge_response
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.sync_service import SyncService
from woo_ebay_sync.models import ProductMapping
from woo_ebay_sync.server import create_app
from woo_ebay_sync.state_store import StateStore


def _woo_sig(body: bytes, secret: str) -> str:
    return base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()


@pytest.mark.asyncio
async def test_health_status_auth_and_webhooks(tmp_path: Path) -> None:
    settings = Settings(
        dry_run=False,
        admin_api_key="top-secret-key",
        woo_webhook_secret="woo-secret",
        ebay_verification_token="verify-token-at-least-32-chars-long!!",
        ebay_notification_endpoint="https://sync.example.com/webhooks/ebay/notifications",
        database_path=tmp_path / "server.db",
    )
    store = StateStore(settings.database_path)
    store.upsert_mapping(
        ProductMapping(
            sku="ITEM-BOWL-1",
            woo_product_id=12,
            ebay_item_id="EB-12",
            ebay_sku="ITEM-BOWL-1",
            last_synced_qty=10,
            last_woo_qty=10,
            last_ebay_qty=10,
        )
    )
    woo = FakeWooClient()
    ebay = FakeEbayClient()
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    app = create_app(settings=settings, sync_service=service, store=store, enable_scheduler=False)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Health
            resp = await client.get("/health")
            assert resp.status_code == 200
            assert resp.json()["mapped_skus"] == 1

            # Status requires X-API-Key
            assert (await client.get("/status")).status_code == 401
            resp = await client.get("/status", headers={"X-API-Key": "top-secret-key"})
            assert resp.status_code == 200
            assert resp.json()["mapped_skus"] == 1

            # Trigger full sync (scheduler reconciliation)
            resp = await client.post(
                "/sync/trigger",
                headers={"X-API-Key": "top-secret-key"},
                json={"mode": "inventory", "trigger_source": "scheduler", "dry_run": True},
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "completed"
            assert resp.json()["trigger_source"] == "scheduler"

            # Targeted single-SKU sync endpoint requires auth and avoids full catalog scans
            assert (await client.post("/sync/sku", json={"sku": "ITEM-BOWL-1"})).status_code == 401
            full_calls_before = woo.full_catalog_calls
            resp = await client.post(
                "/sync/sku",
                headers={"X-API-Key": "top-secret-key"},
                json={"sku": "SKU-UNKNOWN", "dry_run": True},
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "unmapped"
            assert woo.full_catalog_calls == full_calls_before

            # WooCommerce ping
            resp = await client.post("/webhooks/woocommerce/order", content=b"webhook_id=42")
            assert resp.status_code == 200
            assert resp.json() == {"status": "pong"}

            # WooCommerce invalid signature
            order_bytes = json.dumps(
                {"id": 555, "status": "processing", "line_items": [{"sku": "ITEM-BOWL-1", "quantity": 2}]}
            ).encode()
            resp = await client.post(
                "/webhooks/woocommerce/order",
                content=order_bytes,
                headers={"X-WC-Webhook-Signature": "wrong"},
            )
            assert resp.status_code == 401

            # WooCommerce valid signature
            resp = await client.post(
                "/webhooks/woocommerce/order",
                content=order_bytes,
                headers={"X-WC-Webhook-Signature": _woo_sig(order_bytes, "woo-secret")},
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "processed"
            assert ebay.stock_updates[-1] == ("EB-12", "ITEM-BOWL-1", 8)

            # eBay GET verification challenge
            resp = await client.get(
                "/webhooks/ebay/notifications", params={"challenge_code": "xyz987"}
            )
            assert resp.status_code == 200
            assert resp.json()["challengeResponse"] == compute_ebay_challenge_response(
                "xyz987",
                settings.ebay_verification_token,
                settings.ebay_notification_endpoint,
            )

            # eBay Marketplace Account Deletion JSON
            resp = await client.post(
                "/webhooks/ebay/notifications",
                json={
                    "metadata": {"topic": "MARKETPLACE_ACCOUNT_DELETION"},
                    "notification": {"notificationId": "del-1"},
                },
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "acknowledged"

            # eBay Trading XML FixedPriceTransaction
            xml_notif = """<?xml version="1.0" encoding="utf-8"?>
            <soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">
              <soapenv:Body>
                <GetItemTransactionsResponse xmlns="urn:ebay:apis:eBLBaseComponents">
                  <NotificationEventName>FixedPriceTransaction</NotificationEventName>
                  <Item><ItemID>EB-12</ItemID><SKU>ITEM-BOWL-1</SKU></Item>
                  <TransactionArray>
                    <Transaction>
                      <TransactionID>TX-9988</TransactionID>
                      <QuantityPurchased>3</QuantityPurchased>
                    </Transaction>
                  </TransactionArray>
                </GetItemTransactionsResponse>
              </soapenv:Body>
            </soapenv:Envelope>"""
            resp = await client.post(
                "/webhooks/ebay/notifications",
                content=xml_notif.encode("utf-8"),
                headers={"Content-Type": "text/xml"},
            )
            assert resp.status_code == 200
            assert resp.json()["status"] == "processed"
            # 8 - 3 = 5
            assert woo.stock_updates[-1] == (12, None, 5)

            # Audit log endpoint requires X-API-Key and returns persistent change records
            resp = await client.get("/audit")
            assert resp.status_code == 401

            resp = await client.get("/audit", headers={"X-API-Key": "top-secret-key"})
            assert resp.status_code == 200
            audit_data = resp.json()
            assert audit_data["count"] >= 2
            event_types = [e["event_type"] for e in audit_data["events"]]
            assert "woo_order_deduct" in event_types
            assert "ebay_order_deduct" in event_types
            for ev in audit_data["events"]:
                assert ev["details"]["store"] in ("woocommerce", "ebay", "woocommerce+ebay", "none")
