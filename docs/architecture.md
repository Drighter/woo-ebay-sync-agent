# Architecture & System Design

## High-Level Component Architecture

```mermaid
flowchart LR
    subgraph External["External Commerce Platforms"]
        WOO["WooCommerce Store\nREST API v3 + Webhooks"]
        EBAY["eBay Seller Store\nTrading API XML + Sell Inventory API\n+ Platform Notifications"]
    end

    subgraph Agent["Woo-eBay Sync Agent (Python / FastAPI)"]
        HTTP["FastAPI Server\n/webhooks/*, /sync/trigger, /sync/sku, /health"]
        SCHED["Cloud Scheduler (every 45 min)\n(or One-Shot CLI / Cron)"]
        SVC["SyncService\n(asyncio.Lock serialized)"]
        DEDUP["Size-Aware Duplicate Guard\n(holds likely duplicates)"]
        CAT["Catalog Mapper\n(Simple & Variable Drafts)"]
        REC["Reconciliation Engine\n(3-Way Delta Math)"]
        WOOC["WooCommerceClient\n(httpx + tenacity)"]
        EBAYC["EbayClient\n(OAuth2 + Hybrid XML/REST)"]
        DB[("Pluggable StateStore\nSQLite WAL or Firestore Free Tier")]
    end

    WOO -- "Order / Product Webhooks (HMAC)" --> HTTP
    EBAY -- "FixedPriceTransaction / ItemSold" --> HTTP
    HTTP --> SVC
    SCHED --> SVC
    SVC --> DEDUP
    SVC --> CAT
    SVC --> REC
    SVC --> DB
    SVC --> WOOC
    SVC --> EBAYC
    WOOC <--> WOO
    EBAYC <--> EBAY
```

---

## Core Synchronization Flows

### Operating Policy: Webhooks Primary + 45-Minute Scheduled Reconciliation
1. **Sale Events (Webhooks Primary — Targeted SKU Sync Only):**
   - Incoming WooCommerce order webhooks (`/webhooks/woocommerce/order`) and eBay sale notifications (`/webhooks/ebay/notifications`) **never trigger a full catalog sync**.
   - Mapped SKUs apply the exact sale delta directly to the opposite platform in 1 API call; unmapped SKUs fall back to targeted single-SKU lookup (`WooCommerceClient.find_product_by_sku` + `EbayClient.fetch_single_sku_quantity`) to reconcile only the affected SKU.
2. **Scheduled Reconciliation (Cloud Scheduler Every 45 Minutes — Full Sync Only Here):**
   - Full catalog & inventory reconciliation (`POST /sync/trigger` with `{"mode": "full", "trigger_source": "scheduler"}`) runs exclusively on the **45-minute scheduler** cadence (or explicit operator CLI/API call).
   - Catches any missed webhooks, resolves concurrent-sale drift, and drafts genuinely missing eBay listings in WooCommerce.

### 1. Catalog Sync & Size-Aware Duplicate Guard (eBay -> WooCommerce)
1. Fetch active eBay listings (via `trading`, `inventory`, or `hybrid` mode with bounded `asyncio.Semaphore` concurrency) and all WooCommerce products (`status=any`, including `draft`, `pending`, and `publish`, plus all child variations).
2. Match each eBay listing or variation to WooCommerce using priority order:
   1. Explicit persisted `product_mappings` entry (including SKU-less links imported via `woo-ebay-sync import-mappings`, which support linking individual WooCommerce variations to standalone simple eBay listings).
   2. Exact SKU match (case-insensitive normalized, ignoring generated fallback `EBAY-*` SKUs).
   3. WooCommerce custom metadata `_ebay_item_id` (and `_ebay_sku` for variations).
3. **Size-Aware Duplicate Guard (`ENABLE_DUPLICATE_GUARD=true`):** Before creating a new WooCommerce product from any unmatched eBay listing, score distinctive title-token similarity against existing WooCommerce products while respecting explicit size qualifiers (`XS`, `SMALL`, `MEDIUM`, `LARGE`, `XL`/`JUMBO` never falsely match across different sizes). Potential duplicates (`score >= DUPLICATE_GUARD_THRESHOLD`, default `0.58`) are **held** (`potential_duplicate_held`) for review instead of creating duplicate drafts.
4. For genuinely missing simple or multi-variation listings:
   - Resolve/create WooCommerce categories from eBay category names (cached in `category_cache`).
   - Create WooCommerce product with `status="draft"` (`WOO_NEW_PRODUCT_STATUS`), `manage_stock=true`, price, stock, images, variations (batch-created in chunks of 50), and `_ebay_item_id` / `_ebay_sku` metadata.

### 2. Three-Way Bidirectional Delta Inventory Reconciliation

```mermaid
flowchart TD
    START["Load baseline = last_synced_qty\nRead woo_qty & ebay_qty"] --> HASBASE{"baseline exists?"}
    HASBASE -- "No" --> EQINIT{"woo_qty == ebay_qty?"}
    EQINIT -- "Yes" --> ADOPT["Adopt baseline, no writes"]
    EQINIT -- "No" --> INITCONF["Flag conflict\nResolve via INITIAL_CONFLICT_STRATEGY (min/max/ebay/woo)"]

    HASBASE -- "Yes" --> DELTAS["woo_delta = woo_qty - baseline\nebay_delta = ebay_qty - baseline"]
    DELTAS --> CASE{"Which deltas != 0?"}
    CASE -- "Neither" --> NOOP["No-op (in sync)"]
    CASE -- "Only Woo" --> PUSH_EBAY["target = max(0, woo_qty)\nUpdate eBay + baseline"]
    CASE -- "Only eBay" --> PUSH_WOO["target = max(0, ebay_qty)\nUpdate Woo + baseline"]
    CASE -- "Both (+ and +)" --> RESTOCK{"woo_qty == ebay_qty?"}
    RESTOCK -- "Yes" --> IDENT["Adopt shared restock\n(no double counting)"]
    RESTOCK -- "No" --> RCONF["Flag conflict\nResolve via CONCURRENT_RESTOCK_STRATEGY"]
    CASE -- "Both (- and -) or Mixed" --> COMBINE["target = max(0, baseline + woo_delta + ebay_delta)\nUpdate differing platform(s) + baseline"]
```

### 3. Real-Time Webhook Echo Suppression & Idempotency
- Every webhook event carries a deterministic idempotency key stored in `inventory_events`:
  - WooCommerce order deductions normalize `processing`, `completed`, and `on-hold` to `woo:order:{order_id}:deduct` so order status transitions never double-deduct stock.
  - Order cancellations/refunds use `woo:order:{order_id}:restore` and only restore stock if `:deduct` was previously applied.
  - eBay order notifications use `ebay:order:{event_id}`.
- When the agent pushes a stock update to WooCommerce, it records `last_pushed_to_woo_at`. Subsequent WooCommerce `product.updated` webhooks arriving within `ECHO_SUPPRESSION_SECONDS` (default 30s) or matching `last_synced_qty` are silently ignored to prevent infinite sync loops.

---

## Architectural Decision Records (ADRs)

### ADR-001: Hybrid eBay API Mode (`trading` + `inventory`)
- **Context:** eBay's Sell Inventory API only returns items originally created via or migrated to the Inventory API, whereas Seller Hub listings require the Trading XML API.
- **Decision:** Support `EBAY_API_MODE=hybrid|trading|inventory` with bounded async concurrency (`EBAY_TRADING_CONCURRENCY=8`), tracking `ebay_api_source` per SKU so inventory updates always target the owning API.

### ADR-002: Pluggable Free-Tier State Backends (`sqlite` & `firestore`)
- **Context:** Staying at $0/month requires local embedded storage for Docker/cron and serverless persistence for scale-to-zero Cloud Run (`--min-instances=0`, where local disk is ephemeral).
- **Decision:** Define `StateStoreProtocol` implemented by both `StateStore` (SQLite WAL) and `FirestoreStateStore` (Google Cloud Firestore Always Free tier), selected via `STATE_BACKEND=sqlite|firestore`.

### ADR-003: Draft-by-Default + Size-Aware Duplicate Guard
- **Context:** Unlinked eBay catalogs without Custom Label SKUs can duplicate existing WooCommerce variable/pack-size products if imported blindly.
- **Decision:** Create newly imported products with `status="draft"` (still fetched via `status=any` so they are never duplicated) and run a size-aware Duplicate Guard that holds likely matches for review before drafting.
