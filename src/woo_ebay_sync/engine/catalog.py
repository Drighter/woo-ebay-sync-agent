"""Translates normalized eBay listings into WooCommerce REST API v3 payloads."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from woo_ebay_sync.models import EbayListing, EbayVariation


def _dedupe_urls(urls: list[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for url in urls:
        clean = url.strip()
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return ordered


def _base_meta_data(listing: EbayListing) -> list[dict[str, Any]]:
    meta: list[dict[str, Any]] = [
        {"key": "_ebay_item_id", "value": listing.ebay_item_id},
        {"key": "_ebay_sku", "value": listing.sku},
        {"key": "_ebay_api_source", "value": listing.api_source.value},
        {"key": "_woo_ebay_synced_at", "value": datetime.now(UTC).isoformat()},
    ]
    if listing.listing_url:
        meta.append({"key": "_ebay_listing_url", "value": listing.listing_url})
    if listing.offer_id:
        meta.append({"key": "_ebay_offer_id", "value": listing.offer_id})
    if listing.sku_was_generated:
        meta.append({"key": "_ebay_sku_generated", "value": "true"})
    return meta


def build_simple_product_payload(
    listing: EbayListing,
    *,
    category_ids: list[int] | None = None,
    status: str = "draft",
) -> dict[str, Any]:
    """Build a WooCommerce simple product creation payload from an eBay listing."""
    images = [{"src": url} for url in _dedupe_urls(listing.image_urls)]
    payload: dict[str, Any] = {
        "name": listing.title,
        "type": "simple",
        "status": status,
        "sku": listing.sku,
        "regular_price": f"{listing.price:.2f}",
        "description": listing.description,
        "short_description": listing.short_description,
        "manage_stock": True,
        "stock_quantity": max(0, listing.quantity),
        "stock_status": "instock" if listing.quantity > 0 else "outofstock",
        "images": images,
        "meta_data": _base_meta_data(listing),
    }
    if category_ids:
        payload["categories"] = [{"id": cid} for cid in category_ids]
    return payload


def build_variation_payload(
    variation: EbayVariation,
    *,
    sku_override: str | None = None,
) -> dict[str, Any]:
    """Build a single WooCommerce variation payload from an eBay variation."""
    meta: list[dict[str, Any]] = [
        {"key": "_ebay_item_id", "value": variation.ebay_item_id},
        {"key": "_ebay_sku", "value": variation.sku},
        {"key": "_ebay_api_source", "value": variation.api_source.value},
        {"key": "_woo_ebay_synced_at", "value": datetime.now(UTC).isoformat()},
    ]
    if variation.offer_id:
        meta.append({"key": "_ebay_offer_id", "value": variation.offer_id})

    woo_sku = sku_override or variation.sku
    payload: dict[str, Any] = {
        "sku": woo_sku,
        "regular_price": f"{variation.price:.2f}",
        "manage_stock": True,
        "stock_quantity": max(0, variation.quantity),
        "stock_status": "instock" if variation.quantity > 0 else "outofstock",
        "attributes": [
            {"name": attr_name, "option": attr_val}
            for attr_name, attr_val in variation.attributes.items()
        ],
        "meta_data": meta,
    }
    if variation.image_urls:
        payload["image"] = {"src": variation.image_urls[0]}
    return payload


def build_variable_product_payload(
    listing: EbayListing,
    *,
    category_ids: list[int] | None = None,
    status: str = "draft",
    used_skus: set[str] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Build WooCommerce variable parent + child variation payloads from an eBay listing."""
    attr_options: dict[str, list[str]] = {}
    all_images = list(listing.image_urls)
    for var in listing.variations:
        for attr_name, attr_val in var.attributes.items():
            opts = attr_options.setdefault(attr_name, [])
            if attr_val not in opts:
                opts.append(attr_val)
        if not listing.image_urls and var.image_urls:
            all_images.extend(var.image_urls)

    attributes_payload = [
        {
            "name": name,
            "position": idx,
            "visible": True,
            "variation": True,
            "options": options,
        }
        for idx, (name, options) in enumerate(attr_options.items())
    ]

    parent_payload: dict[str, Any] = {
        "name": listing.title,
        "type": "variable",
        "status": status,
        "sku": listing.sku,
        "description": listing.description,
        "short_description": listing.short_description,
        "manage_stock": False,
        "images": [{"src": url} for url in _dedupe_urls(all_images)],
        "attributes": attributes_payload,
        "meta_data": _base_meta_data(listing),
    }
    if category_ids:
        parent_payload["categories"] = [{"id": cid} for cid in category_ids]

    taken = {s.strip().lower() for s in (used_skus or set()) if s}
    variation_payloads = []
    for var in listing.variations:
        sku_override = (
            f"{var.ebay_item_id}-{var.sku}"
            if var.sku.strip().lower() in taken
            else None
        )
        effective_sku = sku_override or var.sku
        taken.add(effective_sku.strip().lower())
        variation_payloads.append(build_variation_payload(var, sku_override=sku_override))
    return parent_payload, variation_payloads
