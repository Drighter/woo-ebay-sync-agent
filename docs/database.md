# Database & Data Model Specification

The sync agent supports two pluggable, **$0/month free-tier** state backends controlled by `STATE_BACKEND`:

1. **`sqlite` (Default — Local / Docker / Always-Free VM):** Embedded SQLite 3 database with `PRAGMA journal_mode = WAL` and `PRAGMA foreign_keys = ON`. Default path: `./data/sync_state.db` (`DATABASE_PATH`).
2. **`firestore` (GCP Cloud Run Free Tier Scale-to-Zero):** Google Cloud Firestore (Native Mode) — 1 GiB storage, 50,000 reads/day, and 20,000 writes/day free forever. Collections prefixed by `FIRESTORE_COLLECTION_PREFIX` (default `woo_ebay_sync_`):
   - `woo_ebay_sync_product_mappings`
   - `woo_ebay_sync_inventory_events` (atomic `doc.create()` enforces exactly-once idempotency)
   - `woo_ebay_sync_sync_runs`
   - `woo_ebay_sync_category_cache`

---

## Entity-Relationship Overview

```mermaid
erDiagram
    PRODUCT_MAPPINGS {
        TEXT sku PK
        INTEGER woo_product_id
        INTEGER woo_variation_id
        TEXT ebay_item_id
        TEXT ebay_sku
        TEXT ebay_offer_id
        TEXT ebay_api_source
        TEXT product_kind
        INTEGER last_synced_qty
        INTEGER last_woo_qty
        INTEGER last_ebay_qty
        TEXT last_synced_at
        TEXT last_pushed_to_woo_at
        TEXT last_pushed_to_ebay_at
        TEXT updated_at
    }

    INVENTORY_EVENTS {
        TEXT idempotency_key PK
        TEXT source
        TEXT event_type
        TEXT sku
        INTEGER delta
        INTEGER before_qty
        INTEGER after_qty
        TEXT status
        TEXT details_json
        TEXT created_at
    }

    SYNC_RUNS {
        TEXT run_id PK
        TEXT mode
        INTEGER dry_run
        TEXT started_at
        TEXT finished_at
        TEXT status
        TEXT summary_json
    }

    CATEGORY_CACHE {
        TEXT name_normalized PK
        TEXT original_name
        INTEGER woo_category_id
        TEXT updated_at
    }
```

---

## Key Tables & Idempotency Patterns

- **`product_mappings`**: Authoritative link and three-way delta baseline for every synced SKU or variation. Supports linking an individual WooCommerce variation (`woo_product_id`, `woo_variation_id`) directly to a standalone simple eBay listing (`ebay_item_id`) without requiring matching SKUs on eBay.
- **`inventory_events`**: Append-only audit trail and idempotency ledger (`woo:order:{id}:deduct`, `woo:order:{id}:restore`, `ebay:order:{event_id}`, `dedup:hold:{ebay_item_id}`, `reconcile:{run_id}:{sku}`).
- **`sync_runs`**: Serialized `SyncRunSummary` history for scheduled and manual runs.
- **`category_cache`**: Normalized eBay category name -> WooCommerce category ID lookup cache.

## SQLite Backups
```bash
sqlite3 ./data/sync_state.db ".backup './data/sync_state.backup.db'"
```
