"""Main orchestration service coordinating catalog sync, reconciliation, and webhook deltas."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

import structlog

from woo_ebay_sync.clients.ebay import EbayClient, EbayOutOfStockControlError
from woo_ebay_sync.clients.woocommerce import WooCommerceClient
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.catalog import (
    build_simple_product_payload,
    build_variable_product_payload,
    build_variation_payload,
)
from woo_ebay_sync.engine.dedup import find_potential_duplicate
from woo_ebay_sync.engine.reconciliation import (
    compute_inventory_decision,
    is_within_echo_window,
)
from woo_ebay_sync.models import (
    EbayApiSource,
    EbayListing,
    ProductKind,
    ProductMapping,
    SyncEventRecord,
    SyncRunSummary,
    WooProduct,
)
from woo_ebay_sync.state_store import StateStoreProtocol

logger = structlog.get_logger(__name__)

# WooCommerce order statuses that decrement inventory vs restore inventory
WOO_DEDUCT_STATUSES = {"processing", "completed", "on-hold"}
WOO_RESTORE_STATUSES = {"cancelled", "refunded"}


def _norm_sku(sku: str | None) -> str:
    return (sku or "").strip().lower()


class SyncService:
    """Stateful orchestrator for Woo-eBay WooCommerce <-> eBay synchronization."""

    def __init__(
        self,
        settings: Settings,
        store: StateStoreProtocol,
        woo: WooCommerceClient,
        ebay: EbayClient,
    ) -> None:
        self.settings = settings
        self.store = store
        self.woo = woo
        self.ebay = ebay
        self._lock = asyncio.Lock()

    def _log_audit_change(
        self,
        *,
        idempotency_key: str,
        source: str,
        event_type: str,
        store: str,
        action: str,
        sku: str | None = None,
        delta: int | None = None,
        before_qty: int | None = None,
        after_qty: int | None = None,
        status: str = "applied",
        details: dict[str, Any] | None = None,
    ) -> None:
        """Emit both a structured Cloud/console audit log and a persistent state-store event."""
        audit_details = {
            "store": store,
            "action": action,
            **(details or {}),
        }
        logger.info(
            "audit_change",
            store=store,
            action=action,
            event_type=event_type,
            source=source,
            sku=sku,
            before_qty=before_qty,
            after_qty=after_qty,
            delta=delta,
            status=status,
            details=audit_details,
        )
        self.store.record_event(
            SyncEventRecord(
                idempotency_key=idempotency_key,
                source=source,
                event_type=event_type,
                sku=sku,
                delta=delta,
                before_qty=before_qty,
                after_qty=after_qty,
                status=status,
                details=audit_details,
            )
        )

    # ------------------------------------------------------------------
    # Full / Scheduled Sync
    # ------------------------------------------------------------------
    async def run_sync(
        self,
        *,
        mode: Literal["full", "inventory", "catalog"] = "full",
        dry_run: bool | None = None,
        trigger_source: Literal["scheduler", "manual", "cli"] = "scheduler",
    ) -> SyncRunSummary:
        """Execute a full, catalog-only, or inventory-only synchronization pass.

        Intended exclusively for scheduled reconciliation (e.g. Cloud Scheduler every 45 min)
        or explicit manual/CLI runs — never invoked from incoming sale webhooks.
        """
        effective_dry_run = self.settings.dry_run if dry_run is None else dry_run
        run_id = uuid.uuid4().hex[:12]
        summary = SyncRunSummary(
            run_id=run_id,
            mode=mode,
            trigger_source=trigger_source,
            dry_run=effective_dry_run,
            started_at=datetime.now(UTC),
        )

        async with self._lock:
            self.store.save_sync_run(summary)
            try:
                ebay_listings = await self.ebay.fetch_active_listings()
                woo_items = await self.woo.list_all_products()

                summary.ebay_listings_fetched = len(ebay_listings)
                summary.woo_items_fetched = len(woo_items)

                woo_by_sku, woo_by_ebay_id, woo_parents_by_ebay_id, woo_by_id = self._index_woo_catalog(
                    woo_items
                )

                # Phase 1: Catalog sync (create missing eBay items in WooCommerce as draft)
                if mode in ("full", "catalog") and self.settings.enable_catalog_sync:
                    await self._sync_missing_products_to_woo(
                        ebay_listings=ebay_listings,
                        woo_items=woo_items,
                        woo_by_sku=woo_by_sku,
                        woo_by_ebay_id=woo_by_ebay_id,
                        woo_parents_by_ebay_id=woo_parents_by_ebay_id,
                        woo_by_id=woo_by_id,
                        summary=summary,
                        dry_run=effective_dry_run,
                    )

                # Phase 2: Bidirectional three-way delta inventory sync
                if mode in ("full", "inventory") and self.settings.enable_inventory_sync:
                    await self._reconcile_inventory(
                        ebay_listings=ebay_listings,
                        woo_by_sku=woo_by_sku,
                        woo_by_ebay_id=woo_by_ebay_id,
                        woo_by_id=woo_by_id,
                        summary=summary,
                        dry_run=effective_dry_run,
                    )

                summary.status = "completed_with_errors" if summary.errors else "completed"
            except Exception as exc:
                logger.exception("sync_run_failed", run_id=run_id, error=str(exc))
                summary.status = "failed"
                summary.errors.append(str(exc))
            finally:
                summary.finished_at = datetime.now(UTC)
                self.store.save_sync_run(summary)

        logger.info(
            "sync_run_finished",
            run_id=summary.run_id,
            status=summary.status,
            dry_run=summary.dry_run,
            created=summary.products_created_in_woo,
            variations_created=summary.variations_created_in_woo,
            duplicates_held=summary.duplicates_held,
            woo_updates=summary.woo_stock_updates,
            ebay_updates=summary.ebay_stock_updates,
            conflicts=summary.conflicts_logged,
            errors=len(summary.errors),
        )
        return summary

    def _index_woo_catalog(
        self, woo_items: list[WooProduct]
    ) -> tuple[
        dict[str, WooProduct],
        dict[str, WooProduct],
        dict[str, WooProduct],
        dict[tuple[int, int | None], WooProduct],
    ]:
        woo_by_sku: dict[str, WooProduct] = {}
        woo_by_ebay_id: dict[str, WooProduct] = {}
        woo_parents_by_ebay_id: dict[str, WooProduct] = {}
        woo_by_id: dict[tuple[int, int | None], WooProduct] = {}

        for item in woo_items:
            woo_by_id[(item.woo_product_id, item.woo_variation_id)] = item
            if item.sku:
                woo_by_sku[_norm_sku(item.sku)] = item
            if item.product_type == ProductKind.VARIABLE:
                if item.ebay_item_id:
                    woo_parents_by_ebay_id[item.ebay_item_id] = item
                if item.sku:
                    woo_parents_by_ebay_id[f"sku:{_norm_sku(item.sku)}"] = item
            else:
                if item.ebay_item_id and not item.is_variation:
                    woo_by_ebay_id[item.ebay_item_id] = item
                if item.ebay_item_id and item.ebay_sku:
                    woo_by_ebay_id[f"{item.ebay_item_id}:{_norm_sku(item.ebay_sku)}"] = item

        return woo_by_sku, woo_by_ebay_id, woo_parents_by_ebay_id, woo_by_id

    def _find_woo_match_for_simple(
        self,
        listing: EbayListing,
        woo_by_sku: dict[str, WooProduct],
        woo_by_ebay_id: dict[str, WooProduct],
        woo_by_id: dict[tuple[int, int | None], WooProduct],
    ) -> WooProduct | None:
        # 1. Explicit persisted mapping takes highest precedence (scoped to this ebay_item_id)
        existing_map = self.store.get_mapping_by_ebay_item(listing.ebay_item_id, listing.sku)
        if existing_map is None:
            candidate_map = self.store.get_mapping_by_sku(listing.sku)
            if candidate_map and candidate_map.ebay_item_id == listing.ebay_item_id:
                existing_map = candidate_map
        if existing_map:
            mapped_item = woo_by_id.get((existing_map.woo_product_id, existing_map.woo_variation_id))
            if mapped_item is not None:
                return mapped_item

        # 2. Exact SKU match (never hijack a product already linked to a different eBay listing)
        if not listing.sku_was_generated and _norm_sku(listing.sku) in woo_by_sku:
            candidate = woo_by_sku[_norm_sku(listing.sku)]
            if candidate.product_type != ProductKind.VARIABLE and (
                not candidate.ebay_item_id or candidate.ebay_item_id == listing.ebay_item_id
            ):
                return candidate

        # 3. WooCommerce `_ebay_item_id` custom meta
        if listing.ebay_item_id in woo_by_ebay_id:
            return woo_by_ebay_id[listing.ebay_item_id]
        return None

    def _find_woo_match_for_variation(
        self,
        ebay_item_id: str,
        var_sku: str,
        woo_by_sku: dict[str, WooProduct],
        woo_by_ebay_id: dict[str, WooProduct],
        woo_by_id: dict[tuple[int, int | None], WooProduct],
    ) -> WooProduct | None:
        existing_map = self.store.get_mapping_by_ebay_item(ebay_item_id, var_sku)
        if existing_map is None:
            candidate_map = self.store.get_mapping_by_sku(var_sku)
            if candidate_map and candidate_map.ebay_item_id == ebay_item_id:
                existing_map = candidate_map
        if existing_map:
            mapped_item = woo_by_id.get((existing_map.woo_product_id, existing_map.woo_variation_id))
            if mapped_item is not None:
                return mapped_item

        composite = f"{ebay_item_id}:{_norm_sku(var_sku)}"
        if composite in woo_by_ebay_id:
            return woo_by_ebay_id[composite]

        # Never match generic variation SKUs (e.g. "1 Pound", "sku-auc-1") belonging to another eBay item
        if not var_sku.startswith("EBAY-") and _norm_sku(var_sku) in woo_by_sku:
            candidate = woo_by_sku[_norm_sku(var_sku)]
            if not candidate.ebay_item_id or candidate.ebay_item_id == ebay_item_id:
                return candidate
        return None

    async def _resolve_categories(
        self, category_names: list[str], *, dry_run: bool
    ) -> list[int]:
        cat_ids: list[int] = []
        for name in category_names:
            try:
                cid = await self.woo.ensure_category(name, self.store, dry_run=dry_run)
                if cid is not None and cid not in cat_ids:
                    cat_ids.append(cid)
            except Exception as exc:
                logger.warning("category_resolve_failed", name=name, error=str(exc))
        return cat_ids

    async def _sync_missing_products_to_woo(
        self,
        *,
        ebay_listings: list[EbayListing],
        woo_items: list[WooProduct],
        woo_by_sku: dict[str, WooProduct],
        woo_by_ebay_id: dict[str, WooProduct],
        woo_parents_by_ebay_id: dict[str, WooProduct],
        woo_by_id: dict[tuple[int, int | None], WooProduct],
        summary: SyncRunSummary,
        dry_run: bool,
    ) -> None:
        now = datetime.now(UTC)
        create_limit = self.settings.max_products_created_per_run

        for listing in ebay_listings:
            if create_limit > 0 and summary.products_created_in_woo >= create_limit:
                logger.info(
                    "catalog_sync_batch_cap_reached",
                    limit=create_limit,
                    created=summary.products_created_in_woo,
                )
                break
            try:
                if not listing.is_variable:
                    matched = self._find_woo_match_for_simple(
                        listing, woo_by_sku, woo_by_ebay_id, woo_by_id
                    )
                    if matched is not None:
                        continue
                    # Never re-import an eBay listing already created previously (e.g. if store owner trashed it)
                    if self.store.has_event(
                        f"catalog:create:simple:{listing.ebay_item_id}:{listing.sku}"
                    ):
                        logger.info(
                            "catalog_skip_previously_created",
                            ebay_item_id=listing.ebay_item_id,
                            sku=listing.sku,
                        )
                        continue

                    if self.settings.enable_duplicate_guard:
                        dup = find_potential_duplicate(
                            listing,
                            woo_items,
                            threshold=self.settings.duplicate_guard_threshold,
                        )
                        if dup is not None:
                            summary.duplicates_held += 1
                            hold_info = {
                                "action": "hold_potential_duplicate",
                                "ebay_item_id": listing.ebay_item_id,
                                "ebay_sku": listing.sku,
                                "ebay_title": listing.title,
                                "matched_woo_product_id": dup.woo_product_id,
                                "matched_woo_name": dup.woo_name,
                                "score": dup.score,
                                "reason": dup.reason,
                            }
                            summary.planned_actions.append(hold_info)
                            logger.info("duplicate_guard_held", **hold_info)
                            if not dry_run:
                                self.store.record_event(
                                    SyncEventRecord(
                                        idempotency_key=f"dedup:hold:{listing.ebay_item_id}",
                                        source="dedup_guard",
                                        event_type="potential_duplicate_held",
                                        sku=listing.sku,
                                        status="held",
                                        details=hold_info,
                                    )
                                )
                            continue

                    category_ids = await self._resolve_categories(
                        listing.categories, dry_run=dry_run
                    )
                    payload = build_simple_product_payload(
                        listing,
                        category_ids=category_ids,
                        status=self.settings.woo_new_product_status,
                    )

                    if dry_run:
                        summary.products_created_in_woo += 1
                        summary.planned_actions.append(
                            {
                                "action": "create_woo_simple_product",
                                "sku": listing.sku,
                                "ebay_item_id": listing.ebay_item_id,
                                "title": listing.title,
                                "status": payload["status"],
                                "quantity": listing.quantity,
                            }
                        )
                        continue

                    created = await self.woo.create_product(payload)
                    woo_id = int(created["id"])
                    new_woo = WooProduct(
                        woo_product_id=woo_id,
                        sku=listing.sku,
                        name=listing.title,
                        product_type=ProductKind.SIMPLE,
                        status=str(created.get("status") or self.settings.woo_new_product_status),
                        manage_stock=True,
                        stock_quantity=listing.quantity,
                        regular_price=f"{listing.price:.2f}",
                        ebay_item_id=listing.ebay_item_id,
                        ebay_sku=listing.sku,
                    )
                    woo_by_sku[_norm_sku(listing.sku)] = new_woo
                    woo_by_ebay_id[listing.ebay_item_id] = new_woo
                    woo_by_id[(woo_id, None)] = new_woo
                    woo_items.append(new_woo)

                    self.store.upsert_mapping(
                        ProductMapping(
                            sku=listing.sku,
                            woo_product_id=woo_id,
                            woo_variation_id=None,
                            ebay_item_id=listing.ebay_item_id,
                            ebay_sku=listing.sku,
                            ebay_offer_id=listing.offer_id,
                            ebay_api_source=listing.api_source,
                            product_kind=ProductKind.SIMPLE,
                            last_synced_qty=listing.quantity,
                            last_woo_qty=listing.quantity,
                            last_ebay_qty=listing.quantity,
                            last_synced_at=now,
                            last_pushed_to_woo_at=now,
                        )
                    )
                    self._log_audit_change(
                        idempotency_key=f"catalog:create:simple:{listing.ebay_item_id}:{listing.sku}",
                        source="ebay",
                        event_type="woo_product_created",
                        store="woocommerce",
                        action="create_simple_product",
                        sku=listing.sku,
                        after_qty=listing.quantity,
                        details={
                            "run_id": summary.run_id,
                            "woo_product_id": woo_id,
                            "ebay_item_id": listing.ebay_item_id,
                            "title": listing.title,
                            "price": f"{listing.price:.2f}",
                            "status": new_woo.status,
                            "price_changed_on_ebay": False,
                        },
                    )
                    summary.products_created_in_woo += 1
                    continue

                # --- Variable (multi-variation) eBay listing ---
                existing_parent = (
                    woo_parents_by_ebay_id.get(listing.ebay_item_id)
                    or woo_parents_by_ebay_id.get(f"sku:{_norm_sku(listing.sku)}")
                )
                if existing_parent is None:
                    # Check if any variation already exists in WooCommerce -> find its parent ID,
                    # but NEVER hijack a Woo parent linked to a different eBay listing.
                    for var in listing.variations:
                        v_match = self._find_woo_match_for_variation(
                            listing.ebay_item_id, var.sku, woo_by_sku, woo_by_ebay_id, woo_by_id
                        )
                        if v_match is not None:
                            parent_obj = woo_by_id.get((v_match.woo_product_id, None))
                            if parent_obj and parent_obj.ebay_item_id and parent_obj.ebay_item_id != listing.ebay_item_id:
                                continue
                            existing_parent = WooProduct(
                                woo_product_id=v_match.woo_product_id,
                                sku=listing.sku,
                                name=listing.title,
                                product_type=ProductKind.VARIABLE,
                                ebay_item_id=listing.ebay_item_id,
                            )
                            break

                if existing_parent is None:
                    # Never re-import a variable eBay listing already created previously (e.g. trashed by owner)
                    if self.store.has_event(
                        f"catalog:create:variable:{listing.ebay_item_id}"
                    ):
                        logger.info(
                            "catalog_skip_previously_created",
                            ebay_item_id=listing.ebay_item_id,
                            sku=listing.sku,
                        )
                        continue
                    if self.settings.enable_duplicate_guard:
                        dup = find_potential_duplicate(
                            listing,
                            woo_items,
                            threshold=self.settings.duplicate_guard_threshold,
                        )
                        if dup is not None:
                            summary.duplicates_held += 1
                            hold_info = {
                                "action": "hold_potential_duplicate",
                                "ebay_item_id": listing.ebay_item_id,
                                "ebay_sku": listing.sku,
                                "ebay_title": listing.title,
                                "variation_count": len(listing.variations),
                                "matched_woo_product_id": dup.woo_product_id,
                                "matched_woo_name": dup.woo_name,
                                "score": dup.score,
                                "reason": dup.reason,
                            }
                            summary.planned_actions.append(hold_info)
                            logger.info("duplicate_guard_held", **hold_info)
                            if not dry_run:
                                self.store.record_event(
                                    SyncEventRecord(
                                        idempotency_key=f"dedup:hold:{listing.ebay_item_id}",
                                        source="dedup_guard",
                                        event_type="potential_duplicate_held",
                                        sku=listing.sku,
                                        status="held",
                                        details=hold_info,
                                    )
                                )
                            continue

                    category_ids = await self._resolve_categories(
                        listing.categories, dry_run=dry_run
                    )
                    parent_payload, var_payloads = build_variable_product_payload(
                        listing,
                        category_ids=category_ids,
                        status=self.settings.woo_new_product_status,
                        used_skus=set(woo_by_sku.keys()),
                    )

                    if dry_run:
                        summary.products_created_in_woo += 1
                        summary.variations_created_in_woo += len(var_payloads)
                        summary.planned_actions.append(
                            {
                                "action": "create_woo_variable_product",
                                "sku": listing.sku,
                                "ebay_item_id": listing.ebay_item_id,
                                "title": listing.title,
                                "status": parent_payload["status"],
                                "variation_count": len(var_payloads),
                            }
                        )
                        continue

                    created_parent = await self.woo.create_product(parent_payload)
                    parent_id = int(created_parent["id"])
                    created_vars = await self.woo.batch_create_variations(parent_id, var_payloads)

                    new_parent = WooProduct(
                        woo_product_id=parent_id,
                        sku=listing.sku,
                        name=listing.title,
                        product_type=ProductKind.VARIABLE,
                        status=str(created_parent.get("status") or self.settings.woo_new_product_status),
                        ebay_item_id=listing.ebay_item_id,
                    )
                    woo_parents_by_ebay_id[listing.ebay_item_id] = new_parent
                    woo_by_id[(parent_id, None)] = new_parent
                    woo_items.append(new_parent)
                    summary.products_created_in_woo += 1

                    created_by_sku = {
                        _norm_sku(v.get("sku")): v for v in created_vars if v.get("sku")
                    }
                    for var in listing.variations:
                        raw_var = (
                            created_by_sku.get(_norm_sku(var.sku))
                            or created_by_sku.get(_norm_sku(f"{var.ebay_item_id}-{var.sku}"))
                        )
                        if not raw_var or not raw_var.get("id"):
                            continue
                        var_id = int(raw_var["id"])
                        effective_woo_sku = str(raw_var.get("sku") or var.sku)
                        new_var = WooProduct(
                            woo_product_id=parent_id,
                            woo_variation_id=var_id,
                            parent_sku=listing.sku,
                            sku=effective_woo_sku,
                            name=f"{listing.title} - {var.sku}",
                            product_type=ProductKind.VARIATION,
                            manage_stock=True,
                            stock_quantity=var.quantity,
                            regular_price=f"{var.price:.2f}",
                            ebay_item_id=var.ebay_item_id,
                            ebay_sku=var.sku,
                        )
                        woo_by_sku[_norm_sku(effective_woo_sku)] = new_var
                        woo_by_ebay_id[f"{var.ebay_item_id}:{_norm_sku(var.sku)}"] = new_var
                        woo_by_id[(parent_id, var_id)] = new_var
                        self.store.upsert_mapping(
                            ProductMapping(
                                sku=effective_woo_sku,
                                woo_product_id=parent_id,
                                woo_variation_id=var_id,
                                ebay_item_id=var.ebay_item_id,
                                ebay_sku=var.sku,
                                ebay_offer_id=var.offer_id,
                                ebay_api_source=var.api_source,
                                product_kind=ProductKind.VARIATION,
                                last_synced_qty=var.quantity,
                                last_woo_qty=var.quantity,
                                last_ebay_qty=var.quantity,
                                last_synced_at=now,
                                last_pushed_to_woo_at=now,
                            )
                        )
                        summary.variations_created_in_woo += 1

                    self._log_audit_change(
                        idempotency_key=f"catalog:create:variable:{listing.ebay_item_id}",
                        source="ebay",
                        event_type="woo_variable_product_created",
                        store="woocommerce",
                        action="create_variable_product",
                        sku=listing.sku,
                        details={
                            "run_id": summary.run_id,
                            "woo_product_id": parent_id,
                            "ebay_item_id": listing.ebay_item_id,
                            "title": listing.title,
                            "status": new_parent.status,
                            "variations_created": len(created_vars),
                            "variation_ids": [v.get("id") for v in created_vars if v.get("id")],
                            "price_changed_on_ebay": False,
                        },
                    )
                else:
                    # Parent exists — check for any missing child variations
                    missing_vars = [
                        var
                        for var in listing.variations
                        if self._find_woo_match_for_variation(
                            listing.ebay_item_id, var.sku, woo_by_sku, woo_by_ebay_id, woo_by_id
                        )
                        is None
                    ]
                    if not missing_vars:
                        continue

                    if dry_run:
                        summary.variations_created_in_woo += len(missing_vars)
                        summary.planned_actions.append(
                            {
                                "action": "add_missing_woo_variations",
                                "woo_product_id": existing_parent.woo_product_id,
                                "ebay_item_id": listing.ebay_item_id,
                                "missing_skus": [v.sku for v in missing_vars],
                            }
                        )
                        continue

                    taken_skus = set(woo_by_sku.keys())
                    var_payloads = []
                    for v in missing_vars:
                        sku_override = (
                            f"{v.ebay_item_id}-{v.sku}"
                            if _norm_sku(v.sku) in taken_skus
                            else None
                        )
                        effective_sku = sku_override or v.sku
                        taken_skus.add(_norm_sku(effective_sku))
                        var_payloads.append(build_variation_payload(v, sku_override=sku_override))
                    created_vars = await self.woo.batch_create_variations(
                        existing_parent.woo_product_id, var_payloads
                    )
                    created_by_sku = {
                        _norm_sku(v.get("sku")): v for v in created_vars if v.get("sku")
                    }
                    for var in missing_vars:
                        raw_var = (
                            created_by_sku.get(_norm_sku(var.sku))
                            or created_by_sku.get(_norm_sku(f"{var.ebay_item_id}-{var.sku}"))
                        )
                        if not raw_var or not raw_var.get("id"):
                            continue
                        var_id = int(raw_var["id"])
                        effective_woo_sku = str(raw_var.get("sku") or var.sku)
                        new_var = WooProduct(
                            woo_product_id=existing_parent.woo_product_id,
                            woo_variation_id=var_id,
                            parent_sku=listing.sku,
                            sku=effective_woo_sku,
                            name=f"{listing.title} - {var.sku}",
                            product_type=ProductKind.VARIATION,
                            manage_stock=True,
                            stock_quantity=var.quantity,
                            regular_price=f"{var.price:.2f}",
                            ebay_item_id=var.ebay_item_id,
                            ebay_sku=var.sku,
                        )
                        woo_by_sku[_norm_sku(effective_woo_sku)] = new_var
                        woo_by_ebay_id[f"{var.ebay_item_id}:{_norm_sku(var.sku)}"] = new_var
                        woo_by_id[(existing_parent.woo_product_id, var_id)] = new_var
                        self.store.upsert_mapping(
                            ProductMapping(
                                sku=effective_woo_sku,
                                woo_product_id=existing_parent.woo_product_id,
                                woo_variation_id=var_id,
                                ebay_item_id=var.ebay_item_id,
                                ebay_sku=var.sku,
                                ebay_offer_id=var.offer_id,
                                ebay_api_source=var.api_source,
                                product_kind=ProductKind.VARIATION,
                                last_synced_qty=var.quantity,
                                last_woo_qty=var.quantity,
                                last_ebay_qty=var.quantity,
                                last_synced_at=now,
                                last_pushed_to_woo_at=now,
                            )
                        )
                        summary.variations_created_in_woo += 1
                    if created_vars:
                        self._log_audit_change(
                            idempotency_key=(
                                f"catalog:add_vars:{summary.run_id}:{existing_parent.woo_product_id}:{listing.ebay_item_id}"
                            ),
                            source="ebay",
                            event_type="woo_variations_added",
                            store="woocommerce",
                            action="add_missing_variations",
                            sku=listing.sku,
                            details={
                                "run_id": summary.run_id,
                                "woo_product_id": existing_parent.woo_product_id,
                                "ebay_item_id": listing.ebay_item_id,
                                "title": listing.title,
                                "variations_added": len(created_vars),
                                "variation_skus": [v.get("sku") for v in created_vars if v.get("sku")],
                                "variation_ids": [v.get("id") for v in created_vars if v.get("id")],
                                "price_changed_on_ebay": False,
                            },
                        )
            except Exception as exc:
                msg = f"Catalog sync failed for eBay item {listing.ebay_item_id} ({listing.sku}): {exc}"
                logger.error("catalog_sync_item_error", ebay_item_id=listing.ebay_item_id, error=str(exc))
                summary.errors.append(msg)

    async def _reconcile_inventory(
        self,
        *,
        ebay_listings: list[EbayListing],
        woo_by_sku: dict[str, WooProduct],
        woo_by_ebay_id: dict[str, WooProduct],
        woo_by_id: dict[tuple[int, int | None], WooProduct],
        summary: SyncRunSummary,
        dry_run: bool,
    ) -> None:
        now = datetime.now(UTC)

        # Build flat list of stock-bearing units from eBay
        units: list[
            tuple[
                str,
                str,
                str | None,
                EbayApiSource,
                int,
                ProductKind,
                WooProduct | None,
                dict[str, str] | None,
                Decimal | None,
            ]
        ] = []
        for listing in ebay_listings:
            if not listing.is_variable:
                woo_match = self._find_woo_match_for_simple(
                    listing, woo_by_sku, woo_by_ebay_id, woo_by_id
                )
                units.append(
                    (
                        listing.sku,
                        listing.ebay_item_id,
                        listing.offer_id,
                        listing.api_source,
                        listing.quantity,
                        ProductKind.SIMPLE,
                        woo_match,
                        None,
                        listing.price,
                    )
                )
            else:
                for var in listing.variations:
                    woo_match = self._find_woo_match_for_variation(
                        listing.ebay_item_id, var.sku, woo_by_sku, woo_by_ebay_id, woo_by_id
                    )
                    units.append(
                        (
                            var.sku,
                            var.ebay_item_id,
                            var.offer_id,
                            var.api_source,
                            var.quantity,
                            ProductKind.VARIATION,
                            woo_match,
                            var.attributes,
                            var.price,
                        )
                    )

        for (
            sku,
            ebay_item_id,
            offer_id,
            api_source,
            ebay_qty,
            kind,
            woo_match,
            var_attrs,
            var_price,
        ) in units:
            if woo_match is None:
                continue
            try:
                existing_mapping = self.store.get_mapping_by_ebay_item(ebay_item_id, sku)
                if existing_mapping is None:
                    cand_map = self.store.get_mapping_by_sku(sku)
                    if cand_map and cand_map.ebay_item_id == ebay_item_id:
                        existing_mapping = cand_map
                baseline = existing_mapping.last_synced_qty if existing_mapping else None

                decision = compute_inventory_decision(
                    sku=sku,
                    baseline_qty=baseline,
                    woo_qty=woo_match.stock_quantity,
                    ebay_qty=ebay_qty,
                    initial_conflict_strategy=self.settings.initial_conflict_strategy,
                    concurrent_restock_strategy=self.settings.concurrent_restock_strategy,
                )

                if decision.conflict:
                    summary.conflicts_logged += 1
                    logger.warning(
                        "inventory_conflict_detected",
                        sku=sku,
                        baseline=decision.baseline_qty,
                        woo_qty=decision.woo_qty,
                        ebay_qty=decision.ebay_qty,
                        target_qty=decision.target_qty,
                        reason=decision.reason,
                    )

                if dry_run:
                    if decision.update_woo:
                        summary.woo_stock_updates += 1
                    if decision.update_ebay:
                        summary.ebay_stock_updates += 1
                    if decision.update_woo or decision.update_ebay or decision.conflict:
                        summary.planned_actions.append(
                            {
                                "action": "reconcile_inventory",
                                "sku": sku,
                                "baseline_qty": decision.baseline_qty,
                                "woo_qty": decision.woo_qty,
                                "ebay_qty": decision.ebay_qty,
                                "target_qty": decision.target_qty,
                                "update_woo": decision.update_woo,
                                "update_ebay": decision.update_ebay,
                                "conflict": decision.conflict,
                                "reason": decision.reason,
                            }
                        )
                    continue

                pushed_woo_at = existing_mapping.last_pushed_to_woo_at if existing_mapping else None
                pushed_ebay_at = existing_mapping.last_pushed_to_ebay_at if existing_mapping else None

                if decision.update_woo:
                    await self.woo.update_stock(
                        woo_match.woo_product_id,
                        decision.target_qty,
                        variation_id=woo_match.woo_variation_id,
                    )
                    pushed_woo_at = now
                    summary.woo_stock_updates += 1

                ebay_oos_blocked = False
                if decision.update_ebay and not self.settings.ebay_read_only:
                    try:
                        await self.ebay.update_inventory(
                            ebay_item_id=ebay_item_id,
                            sku=sku,
                            quantity=decision.target_qty,
                            api_source=api_source,
                            offer_id=offer_id,
                            variation_attributes=var_attrs,
                            variation_price=var_price,
                            is_variation=(kind == ProductKind.VARIATION),
                        )
                        pushed_ebay_at = now
                        summary.ebay_stock_updates += 1
                    except EbayOutOfStockControlError as exc:
                        ebay_oos_blocked = True
                        summary.conflicts_logged += 1
                        logger.warning(
                            "ebay_out_of_stock_control_required",
                            sku=sku,
                            ebay_item_id=ebay_item_id,
                            requested_qty=decision.target_qty,
                            current_ebay_qty=ebay_qty,
                            error=str(exc),
                        )
                        self.store.record_event(
                            SyncEventRecord(
                                idempotency_key=f"oos_control:{summary.run_id}:{sku}",
                                source="reconciler",
                                event_type="ebay_out_of_stock_control_required",
                                sku=sku,
                                before_qty=ebay_qty,
                                after_qty=ebay_qty,
                                status="conflict",
                                details={
                                    "ebay_item_id": ebay_item_id,
                                    "requested_qty": decision.target_qty,
                                    "current_ebay_qty": ebay_qty,
                                    "reason": str(exc),
                                },
                            )
                        )

                final_ebay_qty = ebay_qty if ebay_oos_blocked else decision.target_qty
                final_woo_qty = decision.target_qty if decision.update_woo else woo_match.stock_quantity
                final_synced_qty = final_ebay_qty if ebay_oos_blocked else decision.target_qty

                self.store.upsert_mapping(
                    ProductMapping(
                        sku=sku,
                        woo_product_id=woo_match.woo_product_id,
                        woo_variation_id=woo_match.woo_variation_id,
                        ebay_item_id=ebay_item_id,
                        ebay_sku=sku,
                        ebay_offer_id=offer_id,
                        ebay_api_source=api_source,
                        product_kind=kind,
                        last_synced_qty=final_synced_qty,
                        last_woo_qty=final_woo_qty,
                        last_ebay_qty=final_ebay_qty,
                        last_synced_at=now,
                        last_pushed_to_woo_at=pushed_woo_at,
                        last_pushed_to_ebay_at=pushed_ebay_at,
                    )
                )

                if decision.update_woo or decision.update_ebay or decision.conflict:
                    stores_touched = []
                    if decision.update_woo:
                        stores_touched.append("woocommerce")
                    if decision.update_ebay and not self.settings.ebay_read_only and not ebay_oos_blocked:
                        stores_touched.append("ebay")
                    self._log_audit_change(
                        idempotency_key=f"reconcile:{summary.run_id}:{sku}",
                        source="reconciler",
                        event_type="inventory_conflict" if decision.conflict else "inventory_reconciled",
                        store="+".join(stores_touched) or "none",
                        action="reconcile_inventory",
                        sku=sku,
                        delta=(
                            decision.target_qty - baseline
                            if baseline is not None
                            else None
                        ),
                        before_qty=baseline,
                        after_qty=final_synced_qty,
                        status="conflict" if decision.conflict else "applied",
                        details={
                            **decision.model_dump(),
                            "run_id": summary.run_id,
                            "woo_product_id": woo_match.woo_product_id,
                            "woo_variation_id": woo_match.woo_variation_id,
                            "ebay_item_id": ebay_item_id,
                            "price_changed": False,
                        },
                    )
            except Exception as exc:
                msg = f"Inventory sync failed for SKU {sku}: {exc}"
                logger.error("inventory_sync_sku_error", sku=sku, error=str(exc))
                summary.errors.append(msg)

    # ------------------------------------------------------------------
    # Targeted Single-SKU Sync (Primary path for sale events — zero full scan)
    # ------------------------------------------------------------------
    async def sync_targeted_sku(
        self,
        *,
        sku: str,
        ebay_item_id: str | None = None,
        dry_run: bool | None = None,
        source: str = "targeted_sku",
    ) -> dict[str, Any]:
        """Reconcile inventory for a single SKU without scanning either catalog."""
        effective_dry_run = self.settings.dry_run if dry_run is None else dry_run
        clean_sku = sku.strip()
        if not clean_sku:
            return {"status": "ignored", "reason": "empty_sku"}

        async with self._lock:
            return await self._reconcile_single_sku_unlocked(
                sku=clean_sku,
                ebay_item_id=ebay_item_id,
                dry_run=effective_dry_run,
                source=source,
            )

    async def _reconcile_single_sku_unlocked(
        self,
        *,
        sku: str,
        ebay_item_id: str | None = None,
        dry_run: bool,
        source: str,
    ) -> dict[str, Any]:
        """Internal single-SKU three-way delta sync (caller holds `self._lock`)."""
        mapping = self.store.get_mapping_by_sku(sku)
        if mapping is None and ebay_item_id:
            mapping = self.store.get_mapping_by_ebay_item(ebay_item_id, sku)

        # Fetch ONLY this single SKU from WooCommerce
        woo_item: WooProduct | None
        if mapping is not None:
            woo_item = await self.woo.get_product_stock(
                mapping.woo_product_id,
                variation_id=mapping.woo_variation_id,
            )
        else:
            woo_item = await self.woo.find_product_by_sku(sku)

        if woo_item is None:
            return {"status": "unmapped", "sku": sku, "reason": "not_found_in_woocommerce"}

        resolved_ebay_item_id = (
            ebay_item_id
            or (mapping.ebay_item_id if mapping else None)
            or woo_item.ebay_item_id
        )
        ebay_lookup = await self.ebay.fetch_single_sku_quantity(
            sku=mapping.ebay_sku if mapping else sku,
            ebay_item_id=resolved_ebay_item_id,
            api_source=mapping.ebay_api_source if mapping else None,
        )
        if ebay_lookup is None:
            return {"status": "unmapped", "sku": sku, "reason": "not_found_in_ebay"}

        ebay_qty, final_ebay_item_id, offer_id, api_source = ebay_lookup
        baseline = mapping.last_synced_qty if mapping else None

        decision = compute_inventory_decision(
            sku=sku,
            baseline_qty=baseline,
            woo_qty=woo_item.stock_quantity,
            ebay_qty=ebay_qty,
            initial_conflict_strategy=self.settings.initial_conflict_strategy,
            concurrent_restock_strategy=self.settings.concurrent_restock_strategy,
        )

        if dry_run:
            return {
                "status": "dry_run",
                "sku": sku,
                "decision": decision.model_dump(),
            }

        now = datetime.now(UTC)
        pushed_woo_at = mapping.last_pushed_to_woo_at if mapping else None
        pushed_ebay_at = mapping.last_pushed_to_ebay_at if mapping else None

        if decision.update_woo:
            await self.woo.update_stock(
                woo_item.woo_product_id,
                decision.target_qty,
                variation_id=woo_item.woo_variation_id,
            )
            pushed_woo_at = now

        ebay_oos_blocked = False
        if decision.update_ebay and not self.settings.ebay_read_only:
            try:
                await self.ebay.update_inventory(
                    ebay_item_id=final_ebay_item_id,
                    sku=mapping.ebay_sku if mapping else sku,
                    quantity=decision.target_qty,
                    api_source=api_source,
                    offer_id=offer_id or (mapping.ebay_offer_id if mapping else None),
                    is_variation=woo_item.is_variation,
                )
                pushed_ebay_at = now
            except EbayOutOfStockControlError as exc:
                ebay_oos_blocked = True
                logger.warning(
                    "ebay_out_of_stock_control_required",
                    sku=sku,
                    ebay_item_id=final_ebay_item_id,
                    requested_qty=decision.target_qty,
                    error=str(exc),
                )
                self.store.record_event(
                    SyncEventRecord(
                        idempotency_key=f"oos_control:{source}:{sku}:{now.isoformat()}",
                        source=source,
                        event_type="ebay_out_of_stock_control_required",
                        sku=sku,
                        before_qty=ebay_qty,
                        after_qty=ebay_qty,
                        status="conflict",
                        details={"ebay_item_id": final_ebay_item_id, "reason": str(exc)},
                    )
                )

        final_qty = ebay_qty if ebay_oos_blocked else decision.target_qty
        self.store.upsert_mapping(
            ProductMapping(
                sku=sku,
                woo_product_id=woo_item.woo_product_id,
                woo_variation_id=woo_item.woo_variation_id,
                ebay_item_id=final_ebay_item_id,
                ebay_sku=mapping.ebay_sku if mapping else sku,
                ebay_offer_id=offer_id or (mapping.ebay_offer_id if mapping else None),
                ebay_api_source=api_source,
                product_kind=(
                    ProductKind.VARIATION if woo_item.is_variation else ProductKind.SIMPLE
                ),
                last_synced_qty=final_qty,
                last_woo_qty=decision.target_qty if decision.update_woo else woo_item.stock_quantity,
                last_ebay_qty=final_qty,
                last_synced_at=now,
                last_pushed_to_woo_at=pushed_woo_at,
                last_pushed_to_ebay_at=pushed_ebay_at,
            )
        )

        if decision.update_woo or decision.update_ebay or decision.conflict:
            stores_touched = []
            if decision.update_woo:
                stores_touched.append("woocommerce")
            if decision.update_ebay and not self.settings.ebay_read_only and not ebay_oos_blocked:
                stores_touched.append("ebay")
            self._log_audit_change(
                idempotency_key=f"targeted:{source}:{sku}:{now.isoformat()}",
                source=source,
                event_type="targeted_sku_conflict" if decision.conflict else "targeted_sku_synced",
                store="+".join(stores_touched) or "none",
                action="targeted_sku_sync",
                sku=sku,
                delta=decision.target_qty - baseline if baseline is not None else None,
                before_qty=baseline,
                after_qty=final_qty,
                status="conflict" if decision.conflict else "applied",
                details={
                    **decision.model_dump(),
                    "woo_product_id": woo_item.woo_product_id,
                    "woo_variation_id": woo_item.woo_variation_id,
                    "ebay_item_id": final_ebay_item_id,
                    "price_changed": False,
                },
            )

        return {
            "status": "synced",
            "sku": sku,
            "decision": decision.model_dump(),
        }

    # ------------------------------------------------------------------
    # Real-time Webhook Delta Handlers (Primary — targeted SKU only)
    # ------------------------------------------------------------------
    async def handle_woo_order_webhook(
        self,
        payload: dict[str, Any],
        *,
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        """Process a WooCommerce order webhook via targeted SKU sync (no full catalog scan)."""
        if not self.settings.enable_inventory_sync or self.settings.ebay_read_only:
            return {"status": "ignored", "reason": "ebay_writes_disabled"}
        effective_dry_run = self.settings.dry_run if dry_run is None else dry_run
        order_id = payload.get("id")
        status = str(payload.get("status") or "").lower()
        if not order_id or status not in (WOO_DEDUCT_STATUSES | WOO_RESTORE_STATUSES):
            return {"status": "ignored", "reason": f"unsupported_order_status:{status}"}

        direction = -1 if status in WOO_DEDUCT_STATUSES else 1
        # Normalize deduction status group so processing -> completed doesn't double-deduct!
        action_bucket = "deduct" if direction == -1 else "restore"
        idempotency_key = f"woo:order:{order_id}:{action_bucket}"

        async with self._lock:
            if self.store.has_event(idempotency_key):
                return {"status": "duplicate", "idempotency_key": idempotency_key}

            # Only restore stock if we previously deducted this order
            if action_bucket == "restore" and not self.store.has_event(f"woo:order:{order_id}:deduct"):
                return {"status": "ignored", "reason": "order_not_previously_deducted"}

            applied: list[dict[str, Any]] = []
            now = datetime.now(UTC)

            for line in payload.get("line_items") or []:
                sku = str(line.get("sku") or "").strip()
                qty = max(0, int(line.get("quantity") or 0))
                if not qty:
                    continue

                mapping = self.store.get_mapping_by_sku(sku) if sku else None
                if mapping is None:
                    woo_prod_id = line.get("product_id")
                    woo_var_id = line.get("variation_id") or None
                    if woo_prod_id:
                        mapping = self.store.get_mapping_by_woo_id(
                            int(woo_prod_id), int(woo_var_id) if woo_var_id else None
                        )

                # If unmapped in local state yet, attempt targeted single-SKU lookup & sync
                if (mapping is None or mapping.last_synced_qty is None) and sku:
                    targeted = await self._reconcile_single_sku_unlocked(
                        sku=sku,
                        dry_run=effective_dry_run,
                        source=f"woo_order:{order_id}",
                    )
                    if targeted.get("status") in ("synced", "dry_run"):
                        applied.append({"sku": sku, "mode": "targeted_sku_sync", **targeted})
                    continue

                if mapping is None or mapping.last_synced_qty is None:
                    continue

                delta = direction * qty
                before_qty = mapping.last_synced_qty
                target_qty = max(0, before_qty + delta)

                if not effective_dry_run:
                    try:
                        await self.ebay.update_inventory(
                            ebay_item_id=mapping.ebay_item_id,
                            sku=mapping.ebay_sku,
                            quantity=target_qty,
                            api_source=mapping.ebay_api_source,
                            offer_id=mapping.ebay_offer_id,
                            is_variation=(mapping.product_kind == ProductKind.VARIATION),
                        )
                        mapping.last_synced_qty = target_qty
                        mapping.last_woo_qty = target_qty
                        mapping.last_ebay_qty = target_qty
                        mapping.last_synced_at = now
                        mapping.last_pushed_to_ebay_at = now
                        self.store.upsert_mapping(mapping)
                    except EbayOutOfStockControlError as exc:
                        logger.warning(
                            "ebay_out_of_stock_control_required",
                            sku=mapping.sku,
                            ebay_item_id=mapping.ebay_item_id,
                            requested_qty=target_qty,
                            error=str(exc),
                        )
                        self.store.record_event(
                            SyncEventRecord(
                                idempotency_key=f"oos_control:woo_order:{order_id}:{mapping.sku}",
                                source="woo_webhook",
                                event_type="ebay_out_of_stock_control_required",
                                sku=mapping.sku,
                                before_qty=before_qty,
                                after_qty=before_qty,
                                status="conflict",
                                details={"ebay_item_id": mapping.ebay_item_id, "reason": str(exc)},
                            )
                        )

                applied.append(
                    {
                        "sku": mapping.sku,
                        "mode": "targeted_delta",
                        "delta": delta,
                        "before_qty": before_qty,
                        "after_qty": target_qty,
                        "dry_run": effective_dry_run,
                    }
                )

            if not effective_dry_run:
                self._log_audit_change(
                    idempotency_key=idempotency_key,
                    source="woo_webhook",
                    event_type=f"woo_order_{action_bucket}",
                    store="ebay",
                    action=f"woo_order_{action_bucket}",
                    details={
                        "order_id": order_id,
                        "order_status": status,
                        "items": applied,
                        "price_changed": False,
                    },
                )

            return {"status": "processed", "idempotency_key": idempotency_key, "items": applied}

    async def handle_woo_product_webhook(
        self,
        payload: dict[str, Any],
        *,
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        """Process a WooCommerce product/variation update webhook with echo suppression."""
        if not self.settings.enable_inventory_sync or self.settings.ebay_read_only:
            return {"status": "ignored", "reason": "ebay_writes_disabled"}
        effective_dry_run = self.settings.dry_run if dry_run is None else dry_run
        sku = str(payload.get("sku") or "").strip()
        product_id = payload.get("id")
        parent_id = payload.get("parent_id")
        if payload.get("stock_quantity") is None:
            return {"status": "ignored", "reason": "no_stock_quantity"}
        new_qty = max(0, int(payload["stock_quantity"]))

        async with self._lock:
            mapping = self.store.get_mapping_by_sku(sku) if sku else None
            if mapping is None and product_id:
                if parent_id:
                    mapping = self.store.get_mapping_by_woo_id(int(parent_id), int(product_id))
                else:
                    mapping = self.store.get_mapping_by_woo_id(int(product_id), None)

            if mapping is None:
                return {"status": "ignored", "reason": "unmapped_product"}

            if mapping.last_synced_qty == new_qty:
                return {"status": "ignored", "reason": "already_at_synced_qty"}

            if is_within_echo_window(
                mapping.last_pushed_to_woo_at,
                window_seconds=self.settings.echo_suppression_seconds,
            ):
                return {"status": "ignored", "reason": "echo_suppressed"}

            before_qty = mapping.last_synced_qty if mapping.last_synced_qty is not None else new_qty
            delta = new_qty - before_qty
            now = datetime.now(UTC)

            if not effective_dry_run:
                try:
                    await self.ebay.update_inventory(
                        ebay_item_id=mapping.ebay_item_id,
                        sku=mapping.ebay_sku,
                        quantity=new_qty,
                        api_source=mapping.ebay_api_source,
                        offer_id=mapping.ebay_offer_id,
                        is_variation=(mapping.product_kind == ProductKind.VARIATION),
                    )
                except EbayOutOfStockControlError as exc:
                    logger.warning(
                        "ebay_out_of_stock_control_required",
                        sku=mapping.sku,
                        ebay_item_id=mapping.ebay_item_id,
                        requested_qty=new_qty,
                        error=str(exc),
                    )
                    self.store.record_event(
                        SyncEventRecord(
                            idempotency_key=f"oos_control:woo_product:{mapping.sku}:{now.isoformat()}",
                            source="woo_webhook",
                            event_type="ebay_out_of_stock_control_required",
                            sku=mapping.sku,
                            before_qty=before_qty,
                            after_qty=before_qty,
                            status="conflict",
                            details={"ebay_item_id": mapping.ebay_item_id, "reason": str(exc)},
                        )
                    )
                    return {
                        "status": "conflict",
                        "reason": "ebay_out_of_stock_control_required",
                        "sku": mapping.sku,
                    }
                mapping.last_synced_qty = new_qty
                mapping.last_woo_qty = new_qty
                mapping.last_ebay_qty = new_qty
                mapping.last_synced_at = now
                mapping.last_pushed_to_ebay_at = now
                self.store.upsert_mapping(mapping)
                self._log_audit_change(
                    idempotency_key=f"woo:product:{mapping.sku}:{now.isoformat()}",
                    source="woo_webhook",
                    event_type="woo_manual_stock_update",
                    store="ebay",
                    action="update_ebay_stock",
                    sku=mapping.sku,
                    delta=delta,
                    before_qty=before_qty,
                    after_qty=new_qty,
                    details={
                        "woo_product_id": mapping.woo_product_id,
                        "woo_variation_id": mapping.woo_variation_id,
                        "ebay_item_id": mapping.ebay_item_id,
                        "price_changed": False,
                    },
                )

            return {
                "status": "processed",
                "sku": mapping.sku,
                "before_qty": before_qty,
                "after_qty": new_qty,
                "dry_run": effective_dry_run,
            }

    async def handle_ebay_order_notification(
        self,
        *,
        event_id: str,
        line_items: list[dict[str, Any]],
        dry_run: bool | None = None,
    ) -> dict[str, Any]:
        """Apply an eBay order/sale notification delta directly to WooCommerce."""
        if not self.settings.enable_inventory_sync:
            return {"status": "ignored", "reason": "inventory_sync_disabled"}
        effective_dry_run = self.settings.dry_run if dry_run is None else dry_run
        idempotency_key = f"ebay:order:{event_id}"

        async with self._lock:
            if self.store.has_event(idempotency_key):
                return {"status": "duplicate", "idempotency_key": idempotency_key}

            applied: list[dict[str, Any]] = []
            now = datetime.now(UTC)

            for item in line_items:
                sku = str(item.get("sku") or "").strip()
                ebay_item_id = str(item.get("ebay_item_id") or "").strip()
                qty_sold = max(0, int(item.get("quantity") or 0))
                if not qty_sold:
                    continue

                mapping = self.store.get_mapping_by_sku(sku) if sku else None
                if mapping is None and ebay_item_id:
                    mapping = self.store.get_mapping_by_ebay_item(ebay_item_id, sku or None)

                # If unmapped in local state yet, attempt targeted single-SKU lookup & sync
                if (mapping is None or mapping.last_synced_qty is None) and sku:
                    targeted = await self._reconcile_single_sku_unlocked(
                        sku=sku,
                        ebay_item_id=ebay_item_id or None,
                        dry_run=effective_dry_run,
                        source=f"ebay_order:{event_id}",
                    )
                    if targeted.get("status") in ("synced", "dry_run"):
                        applied.append({"sku": sku, "mode": "targeted_sku_sync", **targeted})
                    continue

                if mapping is None or mapping.last_synced_qty is None:
                    continue

                before_qty = mapping.last_synced_qty
                target_qty = max(0, before_qty - qty_sold)

                if not effective_dry_run:
                    await self.woo.update_stock(
                        mapping.woo_product_id,
                        target_qty,
                        variation_id=mapping.woo_variation_id,
                    )
                    mapping.last_synced_qty = target_qty
                    mapping.last_woo_qty = target_qty
                    mapping.last_ebay_qty = target_qty
                    mapping.last_synced_at = now
                    mapping.last_pushed_to_woo_at = now
                    self.store.upsert_mapping(mapping)

                applied.append(
                    {
                        "sku": mapping.sku,
                        "mode": "targeted_delta",
                        "delta": -qty_sold,
                        "before_qty": before_qty,
                        "after_qty": target_qty,
                        "dry_run": effective_dry_run,
                    }
                )

            if not effective_dry_run:
                self._log_audit_change(
                    idempotency_key=idempotency_key,
                    source="ebay_notification",
                    event_type="ebay_order_deduct",
                    store="woocommerce",
                    action="deduct_woo_stock",
                    details={
                        "event_id": event_id,
                        "items": applied,
                        "price_changed": False,
                    },
                )

            return {"status": "processed", "idempotency_key": idempotency_key, "items": applied}
