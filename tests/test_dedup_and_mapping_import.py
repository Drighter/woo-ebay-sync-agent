"""Tests for size-aware Duplicate Guard and SKU-less CSV mapping importer."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from tests.test_sync_service import FakeEbayClient, FakeWooClient
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.dedup import (
    extract_size_tags,
    find_potential_duplicate,
    score_duplicate_similarity,
)
from woo_ebay_sync.engine.mapping_import import import_mappings_from_csv
from woo_ebay_sync.engine.sync_service import SyncService
from woo_ebay_sync.models import EbayListing, ProductKind, WooProduct
from woo_ebay_sync.state_store import StateStore


def test_size_tags_separate_small_medium_large_and_xl() -> None:
    assert extract_size_tags("Artisan Cheese Crisp EXTRA LARGE") == {"extra_large"}
    assert extract_size_tags("Artisan Cheese Crisp LARGE") == {"large"}
    assert extract_size_tags("Artisan Cheese Crisp MEDIUM") == {"medium"}
    assert extract_size_tags("Artisan Cheese Crisp SMALL") == {"small"}

    # Different explicit sizes must NEVER be flagged as duplicates
    score, reason = score_duplicate_similarity(
        "10 Pcs FRESH Artisan Cheese Crisp Bulk LARGE Treat Bone Cheese Artisan Crisp",
        "Artisan Cheese Crisp MEDIUM",
    )
    assert score == 0.0
    assert reason.startswith("size_mismatch")


def test_duplicate_guard_catches_pack_size_simple_listing_against_woo_variable() -> None:
    woo_products = [
        WooProduct(
            woo_product_id=1001,
            sku="",
            name="Roasted Almond Trail Bars Gluten Free Baked",
            product_type=ProductKind.VARIABLE,
        ),
        WooProduct(
            woo_product_id=1002,
            sku="",
            name="Artisan Cheese Crisp LARGE",
            product_type=ProductKind.VARIABLE,
        ),
    ]

    duck_ebay = EbayListing(
        ebay_item_id="200000000001",
        sku="EBAY-200000000001",
        title="100 Pack Roasted Almond Trail Bars Gluten Free Baked Bulk",
        price=Decimal("49.99"),
        quantity=20,
        sku_was_generated=True,
    )
    dup = find_potential_duplicate(duck_ebay, woo_products, threshold=0.58)
    assert dup is not None
    assert dup.woo_product_id == 1001

    # Distinct size Yak Chew (SMALL) must NOT match LARGE
    yak_small_ebay = EbayListing(
        ebay_item_id="200000000002",
        sku="EBAY-200000000002",
        title="3 Pcs FRESH Artisan Cheese Crisp Bulk SMALL Treat Bone Cheese Artisan Crisp",
        price=Decimal("14.99"),
        quantity=10,
        sku_was_generated=True,
    )
    assert find_potential_duplicate(yak_small_ebay, woo_products, threshold=0.58) is None

    # Genuinely new product passes cleanly
    new_ebay = EbayListing(
        ebay_item_id="999000111",
        sku="EBAY-999000111",
        title="Bamboo Insulated Travel Mug Leakproof 16oz",
        price=Decimal("22.00"),
        quantity=6,
        sku_was_generated=True,
    )
    assert find_potential_duplicate(new_ebay, woo_products, threshold=0.58) is None


@pytest.mark.asyncio
async def test_sync_service_holds_duplicates_and_uses_csv_mappings_without_ebay_skus(
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "mappings.csv"
    csv_path.write_text(
        "woo_product_id,woo_variation_id,ebay_item_id,action\n"
        "1003,10031,200000000003,link\n"
        "9999,,12345,skip\n",
        encoding="utf-8",
    )

    settings = Settings(
        dry_run=False,
        enable_duplicate_guard=True,
        duplicate_guard_threshold=0.58,
        initial_conflict_strategy="max",
        database_path=tmp_path / "state.db",
    )
    store = StateStore(settings.database_path)

    # Dry-run import makes no changes
    dry_res = import_mappings_from_csv(csv_path, store, dry_run=True)
    assert dry_res.imported == 1
    assert dry_res.skipped == 1
    assert store.count_mappings() == 0

    # Live import links Woo variation 1003/10031 directly to simple eBay item 200000000003
    res = import_mappings_from_csv(csv_path, store, dry_run=False)
    assert res.imported == 1
    assert res.errors == []
    assert store.count_mappings() == 1

    woo = FakeWooClient(
        [
            WooProduct(
                woo_product_id=1003,
                sku="ITEM-323",
                name='Organic Classic Trail Mix 12oz',
                product_type=ProductKind.VARIABLE,
            ),
            WooProduct(
                woo_product_id=1003,
                woo_variation_id=10031,
                parent_sku="ITEM-323",
                sku="",  # Blank variation SKU!
                name="18 Pack",
                product_type=ProductKind.VARIATION,
                stock_quantity=4,
            ),
            WooProduct(
                woo_product_id=1001,
                sku="",
                name="Roasted Almond Trail Bars Gluten Free Baked",
                product_type=ProductKind.VARIABLE,
            ),
        ]
    )
    ebay = FakeEbayClient(
        [
            # 1. Linked via CSV mapping (no SKU on eBay, blank SKU on Woo variation!)
            EbayListing(
                ebay_item_id="200000000003",
                sku="EBAY-200000000003",
                title='18 pcs 12" Organic Classic Trail Mix 12oz Snack Pack',
                price=Decimal("34.90"),
                quantity=9,
                sku_was_generated=True,
            ),
            # 2. Unlinked duplicate -> must be HELD by Duplicate Guard (not created!)
            EbayListing(
                ebay_item_id="200000000001",
                sku="EBAY-200000000001",
                title="100 Pack Roasted Almond Trail Bars Gluten Free Baked Bulk",
                price=Decimal("49.99"),
                quantity=20,
                sku_was_generated=True,
            ),
            # 3. Genuinely missing item -> drafted in WooCommerce!
            EbayListing(
                ebay_item_id="777888999",
                sku="EBAY-777888999",
                title="Bamboo Insulated Travel Mug 16oz",
                price=Decimal("22.00"),
                quantity=6,
                sku_was_generated=True,
            ),
        ]
    )

    service = SyncService(settings, store, woo, ebay)  # type: ignore[arg-type]
    summary = await service.run_sync(mode="full", dry_run=False)

    assert summary.status == "completed"
    # Only travel mug drafted; trail bars held as duplicate; trail mix linked via CSV!
    assert summary.products_created_in_woo == 1
    assert summary.duplicates_held == 1
    assert woo.created_products[0]["name"] == "Bamboo Insulated Travel Mug 16oz"
    assert woo.created_products[0]["status"] == "draft"
    # Trail mix variation 1003/10031 reconciled via INITIAL_CONFLICT_STRATEGY=max (4 vs 9 => 9 pushed to Woo)
    assert woo.stock_updates == [(1003, 10031, 9)]
    assert ebay.stock_updates == []
