"""Integration tests for SyncService (catalog sync, delta reconciliation, webhooks)."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from woo_ebay_sync.clients.ebay import EbayOutOfStockControlError
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.sync_service import SyncService
from woo_ebay_sync.models import (
    EbayApiSource,
    EbayListing,
    EbayVariation,
    ProductKind,
    ProductMapping,
    WooProduct,
)
from woo_ebay_sync.state_store import StateStore


class FakeWooClient:
    def __init__(self, products: list[WooProduct] | None = None) -> None:
        self.products = list(products or [])
        self.created_products: list[dict[str, Any]] = []
        self.created_variations: list[tuple[int, list[dict[str, Any]]]] = []
        self.stock_updates: list[tuple[int, int | None, int]] = []
        self.full_catalog_calls = 0
        self._next_id = 1000

    async def list_all_products(self) -> list[WooProduct]:
        self.full_catalog_calls += 1
        return list(self.products)

    async def find_product_by_sku(self, sku: str) -> WooProduct | None:
        for item in self.products:
            if item.sku.lower() == sku.lower():
                return item
        return None

    async def get_product_stock(
        self, product_id: int, *, variation_id: int | None = None
    ) -> WooProduct:
        for item in self.products:
            if item.woo_product_id == product_id and item.woo_variation_id == variation_id:
                return item
        raise KeyError(f"Woo product {product_id}/{variation_id} not found")

    async def ensure_category(
        self, name: str, store: StateStore, *, dry_run: bool = False
    ) -> int | None:
        cached = store.get_cached_category_id(name)
        if cached is not None:
            return cached
        if dry_run:
            return None
        cat_id = 50 + len(name)
        store.set_cached_category_id(name, cat_id)
        return cat_id

    async def create_product(self, payload: dict[str, Any]) -> dict[str, Any]:
        self._next_id += 1
        record = {"id": self._next_id, **payload}
        self.created_products.append(record)
        return record

    async def batch_create_variations(
        self, product_id: int, variations: list[dict[str, Any]], *, chunk_size: int = 50
    ) -> list[dict[str, Any]]:
        self.created_variations.append((product_id, variations))
        created = []
        for var in variations:
            self._next_id += 1
            created.append({"id": self._next_id, **var})
        return created

    async def update_stock(
        self, product_id: int, quantity: int, *, variation_id: int | None = None
    ) -> dict[str, Any]:
        self.stock_updates.append((product_id, variation_id, quantity))
        for item in self.products:
            if item.woo_product_id == product_id and item.woo_variation_id == variation_id:
                item.stock_quantity = quantity
        return {"id": variation_id or product_id, "stock_quantity": quantity}


class FakeEbayClient:
    def __init__(self, listings: list[EbayListing] | None = None) -> None:
        self.listings = list(listings or [])
        self.stock_updates: list[tuple[str, str, int]] = []
        self.full_catalog_calls = 0
        self.raise_oos_control_for_skus: set[str] = set()

    async def fetch_active_listings(self) -> list[EbayListing]:
        self.full_catalog_calls += 1
        return list(self.listings)

    async def fetch_single_sku_quantity(
        self,
        *,
        sku: str,
        ebay_item_id: str | None = None,
        api_source: EbayApiSource | None = None,
    ) -> tuple[int, str, str | None, EbayApiSource] | None:
        for listing in self.listings:
            if not listing.is_variable and listing.sku.lower() == sku.lower():
                return listing.quantity, listing.ebay_item_id, listing.offer_id, listing.api_source
            for var in listing.variations:
                if var.sku.lower() == sku.lower():
                    return var.quantity, var.ebay_item_id, var.offer_id, var.api_source
        return None

    async def update_inventory(
        self,
        *,
        ebay_item_id: str,
        sku: str,
        quantity: int,
        api_source: EbayApiSource,
        offer_id: str | None = None,
        variation_attributes: dict[str, str] | None = None,
        variation_price: Decimal | None = None,
        is_variation: bool = False,
    ) -> None:
        if sku in self.raise_oos_control_for_skus and quantity == 0:
            raise EbayOutOfStockControlError(
                "At least one of the variations associated with this listing must have a quantity greater than 0."
            )
        self.stock_updates.append((ebay_item_id, sku, quantity))


@pytest.mark.asyncio
async def test_dry_run_makes_zero_mutations(tmp_path: Path) -> None:
    settings = Settings(dry_run=True, database_path=tmp_path / "state.db")
    store = StateStore(settings.database_path)

    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-1",
                sku="ITEM-NEW-1",
                title="Missing Pet Bowl",
                price=Decimal("19.99"),
                quantity=12,
                categories=["Bowls"],
            )
        ]
    )
    woo = FakeWooClient([])
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    summary = await service.run_sync(mode="full", dry_run=True)
    assert summary.status == "completed"
    assert summary.dry_run is True
    assert summary.products_created_in_woo == 1
    assert len(summary.planned_actions) == 1
    assert woo.created_products == []
    assert store.count_mappings() == 0


@pytest.mark.asyncio
async def test_catalog_sync_creates_draft_simple_and_variable_products(tmp_path: Path) -> None:
    settings = Settings(
        dry_run=False,
        woo_new_product_status="draft",
        database_path=tmp_path / "state.db",
    )
    store = StateStore(settings.database_path)

    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-10",
                sku="ITEM-STAND-1",
                title="Deluxe Cat Tree",
                price=Decimal("89.00"),
                quantity=4,
                image_urls=["https://img.example/tree.jpg"],
                categories=["Cat Furniture"],
            ),
            EbayListing(
                ebay_item_id="EB-20",
                sku="ITEM-CORD",
                title="Braided Dog Leash",
                price=Decimal("16.00"),
                quantity=11,
                image_urls=["https://img.example/leash.jpg"],
                categories=["Leashes"],
                variations=[
                    EbayVariation(
                        sku="ITEM-CORD-BLK-4FT",
                        ebay_item_id="EB-20",
                        price=Decimal("16.00"),
                        quantity=6,
                        attributes={"Color": "Black", "Length": "4ft"},
                    ),
                    EbayVariation(
                        sku="ITEM-CORD-RED-6FT",
                        ebay_item_id="EB-20",
                        price=Decimal("19.00"),
                        quantity=5,
                        attributes={"Color": "Red", "Length": "6ft"},
                    ),
                ],
            ),
        ]
    )
    woo = FakeWooClient([])
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    summary = await service.run_sync(mode="full", dry_run=False)
    assert summary.status == "completed"
    assert summary.products_created_in_woo == 2
    assert summary.variations_created_in_woo == 2
    assert all(p["status"] == "draft" for p in woo.created_products)
    assert store.count_mappings() == 3  # 1 simple + 2 variations
    assert store.get_mapping_by_sku("ITEM-STAND-1") is not None
    assert store.get_mapping_by_sku("ITEM-CORD-BLK-4FT") is not None


@pytest.mark.asyncio
async def test_bidirectional_concurrent_sales_reconciliation(tmp_path: Path) -> None:
    settings = Settings(dry_run=False, database_path=tmp_path / "state.db")
    store = StateStore(settings.database_path)

    # Seed baseline of 10 units
    store.upsert_mapping(
        ProductMapping(
            sku="ITEM-PACK-5LB",
            woo_product_id=501,
            ebay_item_id="EB-501",
            ebay_sku="ITEM-PACK-5LB",
            last_synced_qty=10,
            last_woo_qty=10,
            last_ebay_qty=10,
        )
    )

    # 2 sold on Woo (qty=8) and 3 sold on eBay (qty=7) => expected target = 5
    woo = FakeWooClient(
        [
            WooProduct(
                woo_product_id=501,
                sku="ITEM-PACK-5LB",
                name="Organic Dog Kibble 5lb",
                stock_quantity=8,
                ebay_item_id="EB-501",
            )
        ]
    )
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-501",
                sku="ITEM-PACK-5LB",
                title="Organic Dog Kibble 5lb",
                price=Decimal("29.99"),
                quantity=7,
            )
        ]
    )

    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]
    summary = await service.run_sync(mode="inventory", dry_run=False)

    assert summary.woo_stock_updates == 1
    assert summary.ebay_stock_updates == 1
    assert woo.stock_updates == [(501, None, 5)]
    assert ebay.stock_updates == [("EB-501", "ITEM-PACK-5LB", 5)]

    updated = store.get_mapping_by_sku("ITEM-PACK-5LB")
    assert updated is not None
    assert updated.last_synced_qty == 5


@pytest.mark.asyncio
async def test_webhooks_deduct_restore_idempotency_and_echo_suppression(tmp_path: Path) -> None:
    settings = Settings(
        dry_run=False,
        echo_suppression_seconds=30,
        database_path=tmp_path / "state.db",
    )
    store = StateStore(settings.database_path)
    store.upsert_mapping(
        ProductMapping(
            sku="ITEM-PACK-1",
            woo_product_id=77,
            ebay_item_id="EB-77",
            ebay_sku="ITEM-PACK-1",
            last_synced_qty=10,
            last_woo_qty=10,
            last_ebay_qty=10,
        )
    )

    woo = FakeWooClient()
    ebay = FakeEbayClient()
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    # 1. WooCommerce order processing -> deducts 2 on eBay (10 -> 8)
    r1 = await service.handle_woo_order_webhook(
        {"id": 9001, "status": "processing", "line_items": [{"sku": "ITEM-PACK-1", "quantity": 2}]}
    )
    assert r1["status"] == "processed"
    assert ebay.stock_updates[-1] == ("EB-77", "ITEM-PACK-1", 8)

    # 2. Same order transitions to completed -> idempotent, NO double deduction!
    r2 = await service.handle_woo_order_webhook(
        {"id": 9001, "status": "completed", "line_items": [{"sku": "ITEM-PACK-1", "quantity": 2}]}
    )
    assert r2["status"] == "duplicate"
    assert len(ebay.stock_updates) == 1

    # 3. Order cancelled -> restores +2 on eBay (8 -> 10)
    r3 = await service.handle_woo_order_webhook(
        {"id": 9001, "status": "cancelled", "line_items": [{"sku": "ITEM-PACK-1", "quantity": 2}]}
    )
    assert r3["status"] == "processed"
    assert ebay.stock_updates[-1] == ("EB-77", "ITEM-PACK-1", 10)

    # 4. eBay sale notification -> deducts 3 on Woo (10 -> 7) and sets last_pushed_to_woo_at
    r4 = await service.handle_ebay_order_notification(
        event_id="EBAY-ORD-55",
        line_items=[{"ebay_item_id": "EB-77", "sku": "ITEM-PACK-1", "quantity": 3}],
    )
    assert r4["status"] == "processed"
    assert woo.stock_updates[-1] == (77, None, 7)

    # Duplicate eBay notification -> ignored
    r4_dup = await service.handle_ebay_order_notification(
        event_id="EBAY-ORD-55",
        line_items=[{"ebay_item_id": "EB-77", "sku": "ITEM-PACK-1", "quantity": 3}],
    )
    assert r4_dup["status"] == "duplicate"

    # 5. Immediate Woo product webhook within echo suppression window -> ignored
    r5 = await service.handle_woo_product_webhook(
        {"id": 77, "sku": "ITEM-PACK-1", "stock_quantity": 6}
    )
    assert r5["status"] == "ignored"
    assert r5["reason"] == "echo_suppressed"

    # 6. Move last_pushed_to_woo_at into past -> manual edit on Woo now propagates to eBay!
    mapping = store.get_mapping_by_sku("ITEM-PACK-1")
    assert mapping is not None
    mapping.last_pushed_to_woo_at = datetime(2020, 1, 1, tzinfo=UTC)
    store.upsert_mapping(mapping)

    r6 = await service.handle_woo_product_webhook(
        {"id": 77, "sku": "ITEM-PACK-1", "stock_quantity": 15}
    )
    assert r6["status"] == "processed"
    assert ebay.stock_updates[-1] == ("EB-77", "ITEM-PACK-1", 15)
    # Webhooks must NEVER trigger a full catalog scan
    assert woo.full_catalog_calls == 0
    assert ebay.full_catalog_calls == 0


@pytest.mark.asyncio
async def test_targeted_sku_sync_on_unmapped_sale_avoids_full_catalog_scan(tmp_path: Path) -> None:
    settings = Settings(dry_run=False, database_path=tmp_path / "targeted.db")
    assert settings.sync_interval_seconds == 2700  # 45 minutes default
    store = StateStore(settings.database_path)

    # SKU exists in both stores (Woo=9, eBay=7 after sale) but has no mapping row in DB yet
    woo = FakeWooClient(
        [
            WooProduct(
                woo_product_id=808,
                sku="ITEM-PACK-XL",
                name="XL Dental Chew",
                stock_quantity=9,
                ebay_item_id="EB-808",
            )
        ]
    )
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-808",
                sku="ITEM-PACK-XL",
                title="XL Dental Chew",
                price=Decimal("12.99"),
                quantity=7,
            )
        ]
    )
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    # Incoming eBay sale webhook triggers targeted single-SKU sync without full scan
    res = await service.handle_ebay_order_notification(
        event_id="EB-SALE-808",
        line_items=[{"ebay_item_id": "EB-808", "sku": "ITEM-PACK-XL", "quantity": 2}],
    )
    assert res["status"] == "processed"
    assert res["items"][0]["mode"] == "targeted_sku_sync"
    # Initial mismatch resolved by min(9, 7) => 7 pushed to Woo
    assert woo.stock_updates == [(808, None, 7)]
    assert woo.full_catalog_calls == 0
    assert ebay.full_catalog_calls == 0

    mapping = store.get_mapping_by_sku("ITEM-PACK-XL")
    assert mapping is not None
    assert mapping.last_synced_qty == 7


@pytest.mark.asyncio
async def test_max_products_created_per_run_batches_cleanly(tmp_path: Path) -> None:
    settings = Settings(
        dry_run=False,
        enable_duplicate_guard=False,
        max_products_created_per_run=1,
        database_path=tmp_path / "batch.db",
    )
    store = StateStore(settings.database_path)
    woo = FakeWooClient([])
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-B1",
                sku="KP-BATCH-1",
                title="First Missing Product",
                price=Decimal("10.00"),
                quantity=5,
            ),
            EbayListing(
                ebay_item_id="EB-B2",
                sku="KP-BATCH-2",
                title="Second Missing Product",
                price=Decimal("15.00"),
                quantity=3,
            ),
        ]
    )
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    # Run 1 creates only 1 product and completes cleanly
    s1 = await service.run_sync(mode="full", dry_run=False)
    assert s1.status == "completed"
    assert s1.products_created_in_woo == 1
    assert len(woo.created_products) == 1

    # Add first created product to FakeWooClient catalog (simulating Woo persistence)
    woo.products.append(
        WooProduct(
            woo_product_id=woo.created_products[0]["id"],
            sku="KP-BATCH-1",
            name="First Missing Product",
            stock_quantity=5,
            ebay_item_id="EB-B1",
        )
    )

    # Run 2 picks up the 2nd product and completes cleanly
    s2 = await service.run_sync(mode="full", dry_run=False)
    assert s2.status == "completed"
    assert s2.products_created_in_woo == 1
    assert len(woo.created_products) == 2


@pytest.mark.asyncio
async def test_reconcile_handles_ebay_oos_control_as_conflict_without_failing_run(
    tmp_path: Path,
) -> None:
    settings = Settings(dry_run=False, database_path=tmp_path / "oos.db")
    store = StateStore(settings.database_path)
    store.upsert_mapping(
        ProductMapping(
            sku="VAR-LAST-1",
            woo_product_id=501,
            woo_variation_id=5011,
            ebay_item_id="EB-OOS-1",
            ebay_sku="VAR-LAST-1",
            product_kind=ProductKind.VARIATION,
            last_synced_qty=2,
            last_woo_qty=2,
            last_ebay_qty=2,
        )
    )
    woo = FakeWooClient(
        [
            WooProduct(
                woo_product_id=501,
                woo_variation_id=5011,
                sku="VAR-LAST-1",
                name="Bulk Pack - 4 lb",
                product_type=ProductKind.VARIATION,
                stock_quantity=0,
                ebay_item_id="EB-OOS-1",
                ebay_sku="VAR-LAST-1",
            )
        ]
    )
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-OOS-1",
                sku="EBAY-EB-OOS-1",
                title="Bulk Pack",
                price=Decimal("25.00"),
                quantity=2,
                variations=[
                    EbayVariation(
                        sku="VAR-LAST-1",
                        ebay_item_id="EB-OOS-1",
                        price=Decimal("25.00"),
                        quantity=2,
                        attributes={"Size": "4 lb"},
                    )
                ],
            )
        ]
    )
    ebay.raise_oos_control_for_skus.add("VAR-LAST-1")
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    summary = await service.run_sync(mode="inventory", dry_run=False)
    assert summary.status == "completed"
    assert summary.errors == []
    assert summary.conflicts_logged == 1
    assert summary.ebay_stock_updates == 0

    # Mapping preserves truthful live eBay quantity (2) rather than overwriting with rejected 0
    mapping = store.get_mapping_by_sku("VAR-LAST-1")
    assert mapping is not None
    assert mapping.last_ebay_qty == 2
    assert mapping.last_synced_qty == 2


@pytest.mark.asyncio
async def test_ebay_read_only_and_catalog_only_mode_makes_zero_ebay_writes(
    tmp_path: Path,
) -> None:
    settings = Settings(
        dry_run=False,
        enable_catalog_sync=True,
        enable_inventory_sync=False,
        ebay_read_only=True,
        enable_duplicate_guard=False,
        database_path=tmp_path / "ro.db",
    )
    store = StateStore(settings.database_path)
    woo = FakeWooClient([])
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-RO-1",
                sku="KP-RO-1",
                title="Catalog Only Treat",
                price=Decimal("14.95"),
                quantity=10,
            )
        ]
    )
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    summary = await service.run_sync(mode="full", dry_run=False)
    assert summary.status == "completed"
    assert summary.products_created_in_woo == 1
    assert summary.woo_stock_updates == 0
    assert summary.ebay_stock_updates == 0
    assert ebay.stock_updates == []
    assert woo.created_products[0]["regular_price"] == "14.95"
    assert woo.created_products[0]["status"] == "draft"

    # Webhooks must be ignored cleanly without touching eBay or Woo stock
    r_order = await service.handle_woo_order_webhook(
        {"id": 5001, "status": "processing", "line_items": [{"sku": "KP-RO-1", "quantity": 1}]}
    )
    assert r_order["status"] == "ignored"
    r_prod = await service.handle_woo_product_webhook(
        {"id": 1000, "sku": "KP-RO-1", "stock_quantity": 2}
    )
    assert r_prod["status"] == "ignored"
    r_ebay = await service.handle_ebay_order_notification(
        event_id="EB-ORD-RO",
        line_items=[{"ebay_item_id": "EB-RO-1", "sku": "KP-RO-1", "quantity": 1}],
    )
    assert r_ebay["status"] == "ignored"
    assert ebay.stock_updates == []
    assert woo.stock_updates == []


@pytest.mark.asyncio
async def test_generic_variation_skus_do_not_collide_across_different_ebay_items(
    tmp_path: Path,
) -> None:
    settings = Settings(
        dry_run=False,
        enable_duplicate_guard=False,
        database_path=tmp_path / "generic_sku.db",
    )
    store = StateStore(settings.database_path)
    # Existing Woo variable product linked to eBay item EB-A with generic variation SKU "1 Pound"
    woo = FakeWooClient(
        [
            WooProduct(
                woo_product_id=101,
                sku="EBAY-EB-A",
                name="Product A",
                product_type=ProductKind.VARIABLE,
                ebay_item_id="EB-A",
            ),
            WooProduct(
                woo_product_id=101,
                woo_variation_id=1011,
                sku="1 Pound",
                name="Product A - 1 Pound",
                product_type=ProductKind.VARIATION,
                stock_quantity=10,
                ebay_item_id="EB-A",
                ebay_sku="1 Pound",
            ),
        ]
    )
    # Different eBay listing EB-B ALSO uses generic variation SKU "1 Pound" + another variation
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-B",
                sku="EBAY-EB-B",
                title="Completely Separate Product B",
                price=Decimal("19.99"),
                quantity=5,
                variations=[
                    EbayVariation(
                        sku="1 Pound",
                        ebay_item_id="EB-B",
                        price=Decimal("19.99"),
                        quantity=5,
                        attributes={"Size": "1 Pound"},
                    ),
                    EbayVariation(
                        sku="2 Pounds",
                        ebay_item_id="EB-B",
                        price=Decimal("34.99"),
                        quantity=3,
                        attributes={"Size": "2 Pounds"},
                    ),
                ],
            )
        ]
    )
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    summary = await service.run_sync(mode="full", dry_run=False)
    assert summary.status == "completed"
    # EB-B must be created as its OWN separate WooCommerce draft product, NOT attached to product 101!
    assert summary.products_created_in_woo == 1
    assert summary.variations_created_in_woo == 2
    assert woo.created_products[0]["name"] == "Completely Separate Product B"
    assert all(parent_id != 101 for parent_id, _ in woo.created_variations)
    # Colliding generic variation SKU "1 Pound" is automatically scoped as "EB-B-1 Pound"
    created_var_skus = [vp["sku"] for _, batch in woo.created_variations for vp in batch]
    assert "EB-B-1 Pound" in created_var_skus
    assert "2 Pounds" in created_var_skus
    # And EB-B must NOT cross-update EB-A's Woo variation 1011
    assert woo.stock_updates == []
    assert ebay.stock_updates == []


@pytest.mark.asyncio
async def test_previously_imported_item_trashed_by_owner_is_never_recreated(
    tmp_path: Path,
) -> None:
    settings = Settings(
        dry_run=False,
        enable_catalog_sync=True,
        enable_inventory_sync=False,
        ebay_read_only=True,
        enable_duplicate_guard=False,
        database_path=tmp_path / "no_recreate.db",
    )
    store = StateStore(settings.database_path)
    woo = FakeWooClient([])
    ebay = FakeEbayClient(
        [
            EbayListing(
                ebay_item_id="EB-TRAIN-1",
                sku="EBAY-EB-TRAIN-1",
                title="Vintage Model Train Car",
                price=Decimal("49.90"),
                quantity=1,
            )
        ]
    )
    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]

    # Run 1 creates the draft once and records audit event
    s1 = await service.run_sync(mode="catalog", dry_run=False)
    assert s1.products_created_in_woo == 1

    # Store owner trashes the draft (so Woo catalog no longer returns it)
    woo.products.clear()

    # Run 2 sees the prior creation audit event and skips it — never re-creates!
    s2 = await service.run_sync(mode="catalog", dry_run=False)
    assert s2.status == "completed"
    assert s2.products_created_in_woo == 0
    assert len(woo.created_products) == 1
