"""Deterministic three-way bidirectional delta inventory reconciliation logic."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal

from woo_ebay_sync.models import InventoryDecision


def compute_inventory_decision(
    *,
    sku: str,
    baseline_qty: int | None,
    woo_qty: int,
    ebay_qty: int,
    initial_conflict_strategy: Literal["min", "max", "ebay", "woo"] = "min",
    concurrent_restock_strategy: Literal["min", "max", "ebay", "woo"] = "min",
) -> InventoryDecision:
    """Compute target inventory quantity and platform updates using three-way delta math.

    Rules:
    - No baseline yet: if equal, adopt baseline; otherwise resolve via `initial_conflict_strategy`.
    - Only one platform changed from baseline: propagate that platform's value to the other.
    - Both platforms changed:
      - Concurrent sales (both negative) or mixed sale + restock: combine deltas relative to
        baseline (`max(0, baseline + woo_delta + ebay_delta)`).
      - Concurrent identical restock (both positive and equal): adopt shared count without
        double-counting.
      - Concurrent diverging restock (both positive, unequal): flag conflict and resolve via
        `concurrent_restock_strategy`.
    """
    woo_qty = max(0, int(woo_qty))
    ebay_qty = max(0, int(ebay_qty))

    if baseline_qty is None:
        if woo_qty == ebay_qty:
            return InventoryDecision(
                sku=sku,
                baseline_qty=None,
                woo_qty=woo_qty,
                ebay_qty=ebay_qty,
                target_qty=woo_qty,
                update_woo=False,
                update_ebay=False,
                conflict=False,
                reason="initial_baseline_in_sync",
            )

        if initial_conflict_strategy == "ebay":
            target = ebay_qty
        elif initial_conflict_strategy == "woo":
            target = woo_qty
        elif initial_conflict_strategy == "max":
            target = max(woo_qty, ebay_qty)
        else:
            target = min(woo_qty, ebay_qty)

        return InventoryDecision(
            sku=sku,
            baseline_qty=None,
            woo_qty=woo_qty,
            ebay_qty=ebay_qty,
            target_qty=target,
            update_woo=(target != woo_qty),
            update_ebay=(target != ebay_qty),
            conflict=True,
            reason=f"initial_mismatch_resolved_by_{initial_conflict_strategy}",
        )

    woo_delta = woo_qty - baseline_qty
    ebay_delta = ebay_qty - baseline_qty

    # Neither side changed
    if woo_delta == 0 and ebay_delta == 0:
        return InventoryDecision(
            sku=sku,
            baseline_qty=baseline_qty,
            woo_qty=woo_qty,
            ebay_qty=ebay_qty,
            target_qty=baseline_qty,
            woo_delta=0,
            ebay_delta=0,
            update_woo=False,
            update_ebay=False,
            conflict=False,
            reason="in_sync",
        )

    # Only WooCommerce changed
    if woo_delta != 0 and ebay_delta == 0:
        target = max(0, woo_qty)
        return InventoryDecision(
            sku=sku,
            baseline_qty=baseline_qty,
            woo_qty=woo_qty,
            ebay_qty=ebay_qty,
            target_qty=target,
            woo_delta=woo_delta,
            ebay_delta=0,
            update_woo=False,
            update_ebay=(target != ebay_qty),
            conflict=False,
            reason="woo_changed_propagate_to_ebay",
        )

    # Only eBay changed
    if ebay_delta != 0 and woo_delta == 0:
        target = max(0, ebay_qty)
        return InventoryDecision(
            sku=sku,
            baseline_qty=baseline_qty,
            woo_qty=woo_qty,
            ebay_qty=ebay_qty,
            target_qty=target,
            woo_delta=0,
            ebay_delta=ebay_delta,
            update_woo=(target != woo_qty),
            update_ebay=False,
            conflict=False,
            reason="ebay_changed_propagate_to_woo",
        )

    # Both changed concurrently
    if woo_delta > 0 and ebay_delta > 0:
        if woo_qty == ebay_qty:
            return InventoryDecision(
                sku=sku,
                baseline_qty=baseline_qty,
                woo_qty=woo_qty,
                ebay_qty=ebay_qty,
                target_qty=woo_qty,
                woo_delta=woo_delta,
                ebay_delta=ebay_delta,
                update_woo=False,
                update_ebay=False,
                conflict=False,
                reason="concurrent_identical_restock",
            )

        if concurrent_restock_strategy == "max":
            target = max(woo_qty, ebay_qty)
        elif concurrent_restock_strategy == "ebay":
            target = ebay_qty
        elif concurrent_restock_strategy == "woo":
            target = woo_qty
        else:
            target = min(woo_qty, ebay_qty)

        return InventoryDecision(
            sku=sku,
            baseline_qty=baseline_qty,
            woo_qty=woo_qty,
            ebay_qty=ebay_qty,
            target_qty=target,
            woo_delta=woo_delta,
            ebay_delta=ebay_delta,
            update_woo=(target != woo_qty),
            update_ebay=(target != ebay_qty),
            conflict=True,
            reason=f"concurrent_restock_conflict_resolved_by_{concurrent_restock_strategy}",
        )

    # Concurrent sales (both < 0) or mixed sale + restock: combine true deltas
    target = max(0, baseline_qty + woo_delta + ebay_delta)
    reason = (
        "concurrent_sales_delta_combined"
        if (woo_delta < 0 and ebay_delta < 0)
        else "concurrent_mixed_delta_combined"
    )
    return InventoryDecision(
        sku=sku,
        baseline_qty=baseline_qty,
        woo_qty=woo_qty,
        ebay_qty=ebay_qty,
        target_qty=target,
        woo_delta=woo_delta,
        ebay_delta=ebay_delta,
        update_woo=(target != woo_qty),
        update_ebay=(target != ebay_qty),
        conflict=False,
        reason=reason,
    )


def is_within_echo_window(
    last_pushed_at: datetime | None,
    *,
    window_seconds: int,
    now: datetime | None = None,
) -> bool:
    """Return True if a platform push happened within `window_seconds` (likely webhook echo)."""
    if last_pushed_at is None or window_seconds <= 0:
        return False
    current = now or datetime.now(UTC)
    if last_pushed_at.tzinfo is None:
        last_pushed_at = last_pushed_at.replace(tzinfo=UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    return (current - last_pushed_at) <= timedelta(seconds=window_seconds)
