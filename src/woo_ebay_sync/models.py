"""Normalized domain models for eBay listings, WooCommerce products, and sync state."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


def utc_now() -> datetime:
    return datetime.now(UTC)


class EbayApiSource(StrEnum):
    INVENTORY = "inventory"
    TRADING = "trading"


class ProductKind(StrEnum):
    SIMPLE = "simple"
    VARIABLE = "variable"
    VARIATION = "variation"


class EbayVariation(BaseModel):
    """A single purchasable variant inside an eBay multi-variation listing."""

    sku: str
    ebay_item_id: str
    offer_id: str | None = None
    price: Decimal = Field(default=Decimal("0.00"))
    currency: str = "USD"
    quantity: int = Field(default=0, ge=0)
    attributes: dict[str, str] = Field(default_factory=dict)
    image_urls: list[str] = Field(default_factory=list)
    api_source: EbayApiSource = EbayApiSource.TRADING


class EbayListing(BaseModel):
    """Normalized representation of an active eBay listing (simple or multi-variation)."""

    ebay_item_id: str
    sku: str
    title: str
    description: str = ""
    short_description: str = ""
    price: Decimal = Field(default=Decimal("0.00"))
    currency: str = "USD"
    quantity: int = Field(default=0, ge=0)
    image_urls: list[str] = Field(default_factory=list)
    categories: list[str] = Field(default_factory=list)
    listing_url: str | None = None
    offer_id: str | None = None
    inventory_group_key: str | None = None
    api_source: EbayApiSource = EbayApiSource.TRADING
    variations: list[EbayVariation] = Field(default_factory=list)
    sku_was_generated: bool = False

    @property
    def is_variable(self) -> bool:
        return len(self.variations) > 0


class WooProduct(BaseModel):
    """Normalized representation of a WooCommerce product or variation."""

    woo_product_id: int
    woo_variation_id: int | None = None
    parent_sku: str | None = None
    sku: str
    name: str
    product_type: ProductKind = ProductKind.SIMPLE
    status: str = "publish"
    manage_stock: bool = True
    stock_quantity: int = Field(default=0, ge=0)
    regular_price: str = ""
    ebay_item_id: str | None = None
    ebay_sku: str | None = None
    meta_data: dict[str, Any] = Field(default_factory=dict)

    @property
    def is_variation(self) -> bool:
        return self.woo_variation_id is not None


class ProductMapping(BaseModel):
    """Persistent linkage & inventory baseline between a WooCommerce item and eBay SKU."""

    sku: str
    woo_product_id: int
    woo_variation_id: int | None = None
    ebay_item_id: str
    ebay_sku: str
    ebay_offer_id: str | None = None
    ebay_api_source: EbayApiSource = EbayApiSource.TRADING
    product_kind: ProductKind = ProductKind.SIMPLE
    last_synced_qty: int | None = None
    last_woo_qty: int | None = None
    last_ebay_qty: int | None = None
    last_synced_at: datetime | None = None
    last_pushed_to_woo_at: datetime | None = None
    last_pushed_to_ebay_at: datetime | None = None


class InventoryDecision(BaseModel):
    """Computed reconciliation result for a single SKU."""

    sku: str
    baseline_qty: int | None
    woo_qty: int
    ebay_qty: int
    target_qty: int
    woo_delta: int = 0
    ebay_delta: int = 0
    update_woo: bool = False
    update_ebay: bool = False
    conflict: bool = False
    reason: str


class SyncEventRecord(BaseModel):
    """Audit event recorded for inventory changes, product creations, or conflicts."""

    idempotency_key: str
    source: str
    event_type: str
    sku: str | None = None
    delta: int | None = None
    before_qty: int | None = None
    after_qty: int | None = None
    status: str = "applied"
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)


class SyncRunSummary(BaseModel):
    """Structured report returned by every sync run."""

    run_id: str
    mode: str
    trigger_source: str = "scheduler"
    dry_run: bool
    started_at: datetime
    finished_at: datetime | None = None
    status: str = "running"
    ebay_listings_fetched: int = 0
    woo_items_fetched: int = 0
    products_created_in_woo: int = 0
    variations_created_in_woo: int = 0
    duplicates_held: int = 0
    woo_stock_updates: int = 0
    ebay_stock_updates: int = 0
    conflicts_logged: int = 0
    errors: list[str] = Field(default_factory=list)
    planned_actions: list[dict[str, Any]] = Field(default_factory=list)
