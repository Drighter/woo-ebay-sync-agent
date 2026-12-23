"""Unit tests for three-way bidirectional delta inventory reconciliation."""

from datetime import UTC, datetime, timedelta

from woo_ebay_sync.engine.reconciliation import (
    compute_inventory_decision,
    is_within_echo_window,
)


def test_initial_baseline_in_sync() -> None:
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=None, woo_qty=12, ebay_qty=12)
    assert d.target_qty == 12
    assert not d.update_woo
    assert not d.update_ebay
    assert not d.conflict
    assert d.reason == "initial_baseline_in_sync"


def test_initial_mismatch_defaults_to_min() -> None:
    d = compute_inventory_decision(
        sku="SKU-001", baseline_qty=None, woo_qty=10, ebay_qty=6, initial_conflict_strategy="min"
    )
    assert d.target_qty == 6
    assert d.update_woo is True
    assert d.update_ebay is False
    assert d.conflict is True


def test_initial_mismatch_woo_strategy() -> None:
    d = compute_inventory_decision(
        sku="SKU-001", baseline_qty=None, woo_qty=10, ebay_qty=6, initial_conflict_strategy="woo"
    )
    assert d.target_qty == 10
    assert d.update_woo is False
    assert d.update_ebay is True
    assert d.conflict is True


def test_initial_mismatch_max_strategy_prevents_zeroing_out() -> None:
    d = compute_inventory_decision(
        sku="SKU-TEST-01", baseline_qty=None, woo_qty=2, ebay_qty=0, initial_conflict_strategy="max"
    )
    assert d.target_qty == 2
    assert d.update_woo is False
    assert d.update_ebay is True
    assert d.conflict is True


def test_woo_only_change_propagates_to_ebay() -> None:
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=10, woo_qty=7, ebay_qty=10)
    assert d.target_qty == 7
    assert d.woo_delta == -3
    assert d.ebay_delta == 0
    assert d.update_woo is False
    assert d.update_ebay is True
    assert d.conflict is False


def test_ebay_only_change_propagates_to_woo() -> None:
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=10, woo_qty=10, ebay_qty=4)
    assert d.target_qty == 4
    assert d.woo_delta == 0
    assert d.ebay_delta == -6
    assert d.update_woo is True
    assert d.update_ebay is False
    assert d.conflict is False


def test_concurrent_sales_combines_both_deltas() -> None:
    # Baseline 10; 2 sold on Woo (8) and 1 sold on eBay (9) => true stock is 7
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=10, woo_qty=8, ebay_qty=9)
    assert d.target_qty == 7
    assert d.update_woo is True
    assert d.update_ebay is True
    assert d.conflict is False
    assert d.reason == "concurrent_sales_delta_combined"


def test_concurrent_equal_sales_does_not_skip_double_deduction() -> None:
    # Baseline 10; 1 sold on Woo (9) AND 1 sold on eBay (9) => true stock is 8
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=10, woo_qty=9, ebay_qty=9)
    assert d.target_qty == 8
    assert d.update_woo is True
    assert d.update_ebay is True
    assert d.reason == "concurrent_sales_delta_combined"


def test_concurrent_sales_clamps_to_zero() -> None:
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=3, woo_qty=1, ebay_qty=0)
    assert d.target_qty == 0
    assert d.update_woo is True
    assert d.update_ebay is False


def test_concurrent_mixed_restock_and_sale() -> None:
    # Baseline 10; Woo restocked +5 (15), eBay sold -2 (8) => 10 + 5 - 2 = 13
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=10, woo_qty=15, ebay_qty=8)
    assert d.target_qty == 13
    assert d.update_woo is True
    assert d.update_ebay is True
    assert d.reason == "concurrent_mixed_delta_combined"


def test_concurrent_identical_restock_does_not_double_count() -> None:
    # Baseline 5; admin manually set both Woo and eBay to 20 => adopt 20, not 35
    d = compute_inventory_decision(sku="SKU-001", baseline_qty=5, woo_qty=20, ebay_qty=20)
    assert d.target_qty == 20
    assert d.update_woo is False
    assert d.update_ebay is False
    assert d.conflict is False
    assert d.reason == "concurrent_identical_restock"


def test_concurrent_diverging_restock_flags_conflict() -> None:
    d = compute_inventory_decision(
        sku="SKU-001",
        baseline_qty=5,
        woo_qty=20,
        ebay_qty=15,
        concurrent_restock_strategy="min",
    )
    assert d.target_qty == 15
    assert d.update_woo is True
    assert d.update_ebay is False
    assert d.conflict is True


def test_echo_window_helper() -> None:
    now = datetime(2026, 12, 12, 12, 0, 30, tzinfo=UTC)
    recent = now - timedelta(seconds=10)
    stale = now - timedelta(seconds=45)
    assert is_within_echo_window(recent, window_seconds=30, now=now) is True
    assert is_within_echo_window(stale, window_seconds=30, now=now) is False
    assert is_within_echo_window(None, window_seconds=30, now=now) is False
