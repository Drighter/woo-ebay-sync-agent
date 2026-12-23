"""CSV mapping importer for linking existing WooCommerce products/variations to eBay listings without SKUs."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from woo_ebay_sync.models import EbayApiSource, ProductKind, ProductMapping
from woo_ebay_sync.state_store import StateStoreProtocol


@dataclass
class MappingImportResult:
    """Summary of a CSV mapping import run."""

    total_rows: int = 0
    imported: int = 0
    skipped: int = 0
    dry_run: bool = False
    errors: list[str] = field(default_factory=list)
    imported_mappings: list[dict[str, Any]] = field(default_factory=list)


def _parse_optional_int(raw: str | None) -> int | None:
    clean = (raw or "").strip()
    if not clean:
        return None
    return int(clean)


def import_mappings_from_csv(
    csv_path: Path | str,
    store: StateStoreProtocol,
    *,
    dry_run: bool = False,
) -> MappingImportResult:
    """Import approved WooCommerce <-> eBay mappings from a CSV file into the state store.

    Supported CSV columns:
      - `woo_product_id` (or `woo_id`): required integer WooCommerce product ID
      - `woo_variation_id`: optional integer variation ID (blank for simple products)
      - `ebay_item_id`: required string eBay listing ItemID
      - `ebay_sku`: optional eBay SKU / Custom Label (defaults to `EBAY-{ebay_item_id}`)
      - `sku`: optional canonical mapping key (defaults to `ebay_sku` or `WOO-{prod}-{var}`)
      - `ebay_api_source`: optional `trading` (default) or `inventory`
      - `action`: optional `link` (default) or `skip` / `ignore`
    """
    path = Path(csv_path)
    result = MappingImportResult(dry_run=dry_run)

    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for line_no, raw_row in enumerate(reader, start=2):
            result.total_rows += 1
            # Normalize column names to lowercase stripped keys
            row = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}

            action = (row.get("action") or "link").lower()
            if action in ("skip", "ignore", "none", "no"):
                result.skipped += 1
                continue

            woo_id_str = row.get("woo_product_id") or row.get("woo_id") or ""
            ebay_item_id = row.get("ebay_item_id") or ""
            if not woo_id_str or not ebay_item_id:
                result.skipped += 1
                continue

            try:
                woo_product_id = int(woo_id_str)
                woo_variation_id = _parse_optional_int(row.get("woo_variation_id"))
            except ValueError as exc:
                result.errors.append(f"Line {line_no}: invalid WooCommerce ID ({exc})")
                continue

            api_source_raw = (row.get("ebay_api_source") or "trading").lower()
            try:
                api_source = EbayApiSource(api_source_raw)
            except ValueError:
                result.errors.append(f"Line {line_no}: invalid ebay_api_source '{api_source_raw}'")
                continue

            ebay_sku = row.get("ebay_sku") or f"EBAY-{ebay_item_id}"
            canonical_sku = row.get("sku") or ebay_sku
            # Avoid collisions when multiple simple eBay items link to different variations of a SKU-less parent
            if not canonical_sku:
                canonical_sku = (
                    f"WOO-{woo_product_id}-{woo_variation_id}"
                    if woo_variation_id
                    else f"WOO-{woo_product_id}"
                )

            existing = store.get_mapping_by_sku(canonical_sku)
            mapping = ProductMapping(
                sku=canonical_sku,
                woo_product_id=woo_product_id,
                woo_variation_id=woo_variation_id,
                ebay_item_id=ebay_item_id,
                ebay_sku=ebay_sku,
                ebay_offer_id=row.get("ebay_offer_id") or (existing.ebay_offer_id if existing else None),
                ebay_api_source=api_source,
                product_kind=(
                    ProductKind.VARIATION if woo_variation_id is not None else ProductKind.SIMPLE
                ),
                last_synced_qty=existing.last_synced_qty if existing else None,
                last_woo_qty=existing.last_woo_qty if existing else None,
                last_ebay_qty=existing.last_ebay_qty if existing else None,
                last_synced_at=existing.last_synced_at if existing else None,
                last_pushed_to_woo_at=existing.last_pushed_to_woo_at if existing else None,
                last_pushed_to_ebay_at=existing.last_pushed_to_ebay_at if existing else None,
            )

            if not dry_run:
                store.upsert_mapping(mapping)

            result.imported += 1
            result.imported_mappings.append(
                {
                    "sku": mapping.sku,
                    "woo_product_id": mapping.woo_product_id,
                    "woo_variation_id": mapping.woo_variation_id,
                    "ebay_item_id": mapping.ebay_item_id,
                    "ebay_sku": mapping.ebay_sku,
                }
            )

    return result
