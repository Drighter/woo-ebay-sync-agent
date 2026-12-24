"""Async WooCommerce REST API v3 client with retry, pagination, and webhook HMAC verification."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
from typing import Any

import httpx
import structlog
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from woo_ebay_sync.config import Settings
from woo_ebay_sync.models import ProductKind, SyncEventRecord, WooProduct
from woo_ebay_sync.state_store import StateStoreProtocol

logger = structlog.get_logger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class WooTransientError(RuntimeError):
    """Raised on retryable WooCommerce HTTP failures."""


class WooAPIError(RuntimeError):
    """Raised on non-retryable WooCommerce API failures."""


class WooAuthOrWafError(WooAPIError):
    """Raised on HTTP 401/403 (auth failure or WAF challenge); trips circuit breaker to avoid lockouts."""


def verify_woocommerce_webhook_signature(
    payload: bytes, signature_header: str | None, secret: str
) -> bool:
    """Verify WooCommerce `X-WC-Webhook-Signature` (Base64 HMAC-SHA256)."""
    if not secret or not signature_header:
        return False
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()
    expected = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(expected, signature_header.strip())


def _extract_meta_dict(raw_meta: list[dict[str, Any]] | None) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    for entry in raw_meta or []:
        key = entry.get("key")
        if key:
            meta[str(key)] = entry.get("value")
    return meta


def _parse_int_qty(value: Any) -> int:
    if value is None or value == "":
        return 0
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


class WooCommerceClient:
    """Async client for WooCommerce REST API v3."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self.base_url = f"{settings.woo_store_url}/wp-json/wc/v3"
        self._owns_client = http_client is None
        self._blocked_reason: str | None = None
        self._client = http_client or httpx.AsyncClient(
            base_url=self.base_url,
            auth=(settings.woo_consumer_key, settings.woo_consumer_secret),
            timeout=httpx.Timeout(settings.woo_timeout_seconds),
            headers={"Accept": "application/json", "Content-Type": "application/json"},
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> WooCommerceClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    @retry(
        retry=retry_if_exception_type((WooTransientError, httpx.TransportError)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        reraise=True,
    )
    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> tuple[Any, httpx.Headers]:
        if self._blocked_reason is not None:
            raise WooAuthOrWafError(
                f"WooCommerce auth/WAF circuit breaker open (avoiding lockout): {self._blocked_reason}"
            )
        response = await self._client.request(method, path, params=params, json=json_body)
        if response.status_code in RETRYABLE_STATUS_CODES:
            logger.warning(
                "woo_retryable_status",
                method=method,
                path=path,
                status_code=response.status_code,
            )
            raise WooTransientError(f"WooCommerce HTTP {response.status_code}: {response.text[:300]}")
        if response.status_code in (401, 403):
            preview = response.text[:500]
            self._blocked_reason = f"HTTP {response.status_code} on {method} {path}"
            logger.error(
                "woo_auth_or_waf_circuit_breaker_tripped",
                method=method,
                path=path,
                status_code=response.status_code,
            )
            raise WooAuthOrWafError(
                f"WooCommerce HTTP {response.status_code} on {method} {path}: {preview}"
            )
        if response.status_code >= 400:
            raise WooAPIError(f"WooCommerce HTTP {response.status_code} on {method} {path}: {response.text[:500]}")
        data = response.json() if response.content else None
        return data, response.headers

    async def list_all_products(self) -> list[WooProduct]:
        """Fetch all WooCommerce products (including drafts) and expand variable product variations."""
        results: list[WooProduct] = []
        variable_parents: list[tuple[int, str, dict[str, Any]]] = []
        page = 1
        while True:
            rows, headers = await self._request(
                "GET",
                "/products",
                params={
                    "per_page": self.settings.woo_per_page,
                    "page": page,
                    "status": "any",
                },
            )
            if not rows:
                break

            for raw in rows:
                meta = _extract_meta_dict(raw.get("meta_data"))
                raw_type = str(raw.get("type") or "simple").lower()
                product_id = int(raw["id"])
                sku = str(raw.get("sku") or "").strip()

                if raw_type == "variable":
                    parent = WooProduct(
                        woo_product_id=product_id,
                        woo_variation_id=None,
                        sku=sku,
                        name=str(raw.get("name") or ""),
                        product_type=ProductKind.VARIABLE,
                        status=str(raw.get("status") or "publish"),
                        manage_stock=bool(raw.get("manage_stock")),
                        stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
                        regular_price=str(raw.get("regular_price") or ""),
                        ebay_item_id=str(meta["_ebay_item_id"]) if meta.get("_ebay_item_id") else None,
                        ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
                        meta_data=meta,
                    )
                    results.append(parent)
                    variable_parents.append((product_id, sku, meta))
                else:
                    results.append(
                        WooProduct(
                            woo_product_id=product_id,
                            woo_variation_id=None,
                            sku=sku,
                            name=str(raw.get("name") or ""),
                            product_type=ProductKind.SIMPLE,
                            status=str(raw.get("status") or "publish"),
                            manage_stock=bool(raw.get("manage_stock")),
                            stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
                            regular_price=str(raw.get("regular_price") or ""),
                            ebay_item_id=str(meta["_ebay_item_id"]) if meta.get("_ebay_item_id") else None,
                            ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
                            meta_data=meta,
                        )
                    )

            total_pages = int(headers.get("X-WP-TotalPages", "1"))
            if page >= total_pages:
                break
            page += 1

        if variable_parents:
            sem = asyncio.Semaphore(self.settings.woo_concurrency)

            async def _fetch_vars(
                pid: int, psku: str, pmeta: dict[str, Any]
            ) -> list[WooProduct]:
                async with sem:
                    return await self.list_variations(pid, parent_sku=psku, parent_meta=pmeta)

            batches = await asyncio.gather(
                *(_fetch_vars(pid, psku, pmeta) for pid, psku, pmeta in variable_parents)
            )
            for batch in batches:
                results.extend(batch)

        logger.info("woo_catalog_fetched", item_count=len(results))
        return results

    async def list_variations(
        self,
        product_id: int,
        *,
        parent_sku: str | None = None,
        parent_meta: dict[str, Any] | None = None,
    ) -> list[WooProduct]:
        """Fetch all variations for a variable WooCommerce product."""
        variations: list[WooProduct] = []
        page = 1
        parent_ebay_item_id = (
            str(parent_meta["_ebay_item_id"])
            if parent_meta and parent_meta.get("_ebay_item_id")
            else None
        )
        while True:
            rows, headers = await self._request(
                "GET",
                f"/products/{product_id}/variations",
                params={"per_page": self.settings.woo_per_page, "page": page},
            )
            if not rows:
                break

            for raw in rows:
                meta = _extract_meta_dict(raw.get("meta_data"))
                ebay_item_id = (
                    str(meta["_ebay_item_id"])
                    if meta.get("_ebay_item_id")
                    else parent_ebay_item_id
                )
                variations.append(
                    WooProduct(
                        woo_product_id=product_id,
                        woo_variation_id=int(raw["id"]),
                        parent_sku=parent_sku,
                        sku=str(raw.get("sku") or "").strip(),
                        name=str(raw.get("description") or raw.get("sku") or f"Variation {raw['id']}"),
                        product_type=ProductKind.VARIATION,
                        status=str(raw.get("status") or "publish"),
                        manage_stock=bool(raw.get("manage_stock")),
                        stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
                        regular_price=str(raw.get("regular_price") or ""),
                        ebay_item_id=ebay_item_id,
                        ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
                        meta_data=meta,
                    )
                )

            total_pages = int(headers.get("X-WP-TotalPages", "1"))
            if page >= total_pages:
                break
            page += 1

        return variations

    async def find_product_by_sku(self, sku: str) -> WooProduct | None:
        """Targeted single-SKU lookup in WooCommerce without scanning the full catalog."""
        clean_sku = sku.strip()
        if not clean_sku:
            return None

        rows, _ = await self._request(
            "GET",
            "/products",
            params={"sku": clean_sku, "status": "any", "per_page": 10},
        )
        for raw in rows or []:
            meta = _extract_meta_dict(raw.get("meta_data"))
            raw_type = str(raw.get("type") or "simple").lower()
            product_id = int(raw["id"])
            parent_id = int(raw["parent_id"]) if raw.get("parent_id") else None

            if raw_type == "variation" or parent_id:
                return WooProduct(
                    woo_product_id=parent_id or product_id,
                    woo_variation_id=product_id if parent_id else None,
                    sku=str(raw.get("sku") or "").strip(),
                    name=str(raw.get("name") or raw.get("sku") or f"Variation {product_id}"),
                    product_type=ProductKind.VARIATION if parent_id else ProductKind.SIMPLE,
                    status=str(raw.get("status") or "publish"),
                    manage_stock=bool(raw.get("manage_stock")),
                    stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
                    regular_price=str(raw.get("regular_price") or ""),
                    ebay_item_id=str(meta["_ebay_item_id"]) if meta.get("_ebay_item_id") else None,
                    ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
                    meta_data=meta,
                )

            if raw_type == "variable":
                variations = await self.list_variations(product_id, parent_sku=clean_sku, parent_meta=meta)
                for var in variations:
                    if var.sku.lower() == clean_sku.lower():
                        return var
                continue

            return WooProduct(
                woo_product_id=product_id,
                woo_variation_id=None,
                sku=str(raw.get("sku") or "").strip(),
                name=str(raw.get("name") or ""),
                product_type=ProductKind.SIMPLE,
                status=str(raw.get("status") or "publish"),
                manage_stock=bool(raw.get("manage_stock")),
                stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
                regular_price=str(raw.get("regular_price") or ""),
                ebay_item_id=str(meta["_ebay_item_id"]) if meta.get("_ebay_item_id") else None,
                ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
                meta_data=meta,
            )
        return None

    async def get_product_stock(
        self,
        product_id: int,
        *,
        variation_id: int | None = None,
    ) -> WooProduct:
        """Fetch current stock and metadata for a single WooCommerce product or variation."""
        path = (
            f"/products/{product_id}/variations/{variation_id}"
            if variation_id is not None
            else f"/products/{product_id}"
        )
        raw, _ = await self._request("GET", path)
        meta = _extract_meta_dict(raw.get("meta_data"))
        return WooProduct(
            woo_product_id=product_id,
            woo_variation_id=variation_id,
            sku=str(raw.get("sku") or "").strip(),
            name=str(raw.get("name") or raw.get("sku") or f"Product {product_id}"),
            product_type=ProductKind.VARIATION if variation_id is not None else ProductKind.SIMPLE,
            status=str(raw.get("status") or "publish"),
            manage_stock=bool(raw.get("manage_stock")),
            stock_quantity=_parse_int_qty(raw.get("stock_quantity")),
            regular_price=str(raw.get("regular_price") or ""),
            ebay_item_id=str(meta["_ebay_item_id"]) if meta.get("_ebay_item_id") else None,
            ebay_sku=str(meta["_ebay_sku"]) if meta.get("_ebay_sku") else None,
            meta_data=meta,
        )

    async def update_stock(
        self,
        product_id: int,
        quantity: int,
        *,
        variation_id: int | None = None,
    ) -> dict[str, Any]:
        """Set stock quantity on a simple product or product variation."""
        safe_qty = max(0, int(quantity))
        payload = {
            "manage_stock": True,
            "stock_quantity": safe_qty,
            "stock_status": "instock" if safe_qty > 0 else "outofstock",
        }
        path = (
            f"/products/{product_id}/variations/{variation_id}"
            if variation_id is not None
            else f"/products/{product_id}"
        )
        data, _ = await self._request("PUT", path, json_body=payload)
        logger.info(
            "woo_stock_updated",
            store="woocommerce",
            action="update_stock",
            woo_product_id=product_id,
            woo_variation_id=variation_id,
            quantity=safe_qty,
            price_changed=False,
        )
        return data

    async def create_product(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Create a new WooCommerce product (simple or variable parent)."""
        data, _ = await self._request("POST", "/products", json_body=payload)
        logger.info(
            "woo_product_created",
            store="woocommerce",
            action="create_product",
            woo_product_id=data.get("id"),
            sku=data.get("sku"),
            name=data.get("name"),
            regular_price=data.get("regular_price"),
            status=data.get("status"),
            product_type=data.get("type"),
        )
        return data

    async def batch_create_variations(
        self,
        product_id: int,
        variations: list[dict[str, Any]],
        *,
        chunk_size: int = 50,
    ) -> list[dict[str, Any]]:
        """Batch-create variations under a variable WooCommerce product."""
        created: list[dict[str, Any]] = []
        for idx in range(0, len(variations), chunk_size):
            batch = variations[idx : idx + chunk_size]
            data, _ = await self._request(
                "POST",
                f"/products/{product_id}/variations/batch",
                json_body={"create": batch},
            )
            created.extend(data.get("create") or [])
        logger.info(
            "woo_variations_created",
            store="woocommerce",
            action="create_variations",
            woo_product_id=product_id,
            count=len(created),
            variation_ids=[v.get("id") for v in created if v.get("id")],
        )
        return created

    async def ensure_category(
        self,
        name: str,
        store: StateStoreProtocol,
        *,
        dry_run: bool = False,
    ) -> int | None:
        """Resolve a WooCommerce product category ID by name, creating it if absent."""
        clean_name = name.strip()
        if not clean_name:
            return None

        cached = store.get_cached_category_id(clean_name)
        if cached is not None:
            return cached

        rows, _ = await self._request(
            "GET",
            "/products/categories",
            params={"search": clean_name, "per_page": 50},
        )
        for row in rows or []:
            if str(row.get("name") or "").strip().lower() == clean_name.lower():
                cat_id = int(row["id"])
                store.set_cached_category_id(clean_name, cat_id)
                return cat_id

        if dry_run:
            return None

        created, _ = await self._request(
            "POST",
            "/products/categories",
            json_body={"name": clean_name},
        )
        cat_id = int(created["id"])
        store.set_cached_category_id(clean_name, cat_id)
        logger.info(
            "woo_category_created",
            store="woocommerce",
            action="create_category",
            name=clean_name,
            category_id=cat_id,
        )
        store.record_event(
            SyncEventRecord(
                idempotency_key=f"catalog:create:category:{cat_id}:{clean_name.lower()}",
                source="catalog_sync",
                event_type="woo_category_created",
                details={
                    "store": "woocommerce",
                    "action": "create_category",
                    "category_id": cat_id,
                    "name": clean_name,
                },
            )
        )
        return cat_id
