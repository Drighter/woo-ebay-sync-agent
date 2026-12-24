# WooCommerce <-> eBay Sync Agent — Developer Roadmap

## Vision & Goals

Provide a reliable, open-source, **$0/month free-tier** Python synchronization agent that keeps WooCommerce stores and eBay seller accounts continuously synchronized:

- **Webhooks-Primary Bidirectional Inventory Sync:** Real-time WooCommerce and eBay sale notifications execute fast, targeted single-SKU updates without scanning full catalogs, preventing overselling, double-deductions, and echo loops.
- **Automated Duplicate-Protected Catalog Sync (eBay -> WooCommerce):** Detect active simple and multi-variation eBay listings missing from WooCommerce and create them as `draft` products while holding likely duplicates for human review.
- **Zero-Cost Always-Free Deployment:** Run scale-to-zero on **Google Cloud Run (`--min-instances=0`) + Firestore Native + Cloud Scheduler (`every 45 minutes`)**, or self-hosted via **Docker + SQLite WAL + Cloudflare Tunnel**.

---

## Current Milestone: v1.1 — Observability & Enhanced Merchandising

**Focus:** Optional price/listing drift sync, free-tier alerting, and category/media enhancements.

### Planned Tasks

- [ ] Optional bidirectional price sync & non-destructive title/description drift detection
- [ ] Configurable eBay fee markup percentage formula for price sync
- [ ] Exportable duplicate-review CSV directly from CLI (`woo-ebay-sync export-duplicates`)

---

## Completed Milestones & Changelog

### v1.0 — Core Bidirectional Sync Agent & $0/Month Free-Tier Architecture
- [x] Pluggable $0/month state backends (`StateStoreProtocol`): embedded SQLite WAL (`STATE_BACKEND=sqlite`) and Google Cloud Firestore Always Free (`STATE_BACKEND=firestore`) with atomic idempotency tracking
- [x] Async WooCommerce REST API v3 client (paginated catalog fetch across all statuses, concurrent variation fetching, targeted single-SKU lookup, category auto-resolution, stock updates, Base64 HMAC-SHA256 webhook verification)
- [x] Async eBay API client (OAuth 2.0 refresh token management, `ebay-auth` interactive OAuth CLI helper, Trading API XML with bounded `asyncio.Semaphore` concurrency, `ReviseFixedPriceItem` fallback for SKU-less variations, Out-of-Stock Control conflict handling + Sell Inventory API REST `hybrid` mode, SHA-256 notification challenge verification)
- [x] Three-way bidirectional delta inventory reconciliation engine (`compute_inventory_decision`) supporting `min | max | ebay | woo` initial conflict strategies, concurrent-sales delta combination, restock conflict detection, and webhook echo suppression
- [x] Size-aware Duplicate Guard (`engine/dedup.py`) holding likely duplicate eBay listings while keeping explicit size qualifiers (`XS`, `SMALL`, `MEDIUM`, `LARGE`, `XL`) separate
- [x] SKU-less CSV Mapping Importer (`engine/mapping_import.py`, `woo-ebay-sync import-mappings`) supporting 1:1 links between individual WooCommerce variations and standalone simple eBay listings
- [x] Missing product creator translating both simple and multi-variation eBay listings into WooCommerce `draft` products with images, prices, descriptions, categories, `_ebay_item_id` / `_ebay_sku` meta, `(ebay_item_id, sku)` variation-collision isolation, configurable per-run batch capping (`MAX_PRODUCTS_CREATED_PER_RUN`), and optional `EBAY_READ_ONLY=true` hard lock for catalog-only imports
- [x] FastAPI webhook & operations server (`/webhooks/woocommerce/order`, `/webhooks/woocommerce/product`, `/webhooks/ebay/notifications`, `/health`, `/status`, `/audit`, `/sync/trigger`, `/sync/sku`) + universal structured + persistent change audit logging on every mutation + toggleable in-process scheduler (`ENABLE_SCHEDULER=false` for Cloud Run scale-to-zero)
- [x] Full CLI (`woo-ebay-sync serve`, `sync`, `sync-sku`, `import-mappings`, `audit-log`, `ebay-auth`, `status`, `verify-config`, `init-db`)
- [x] Automated test suite (`36` pytest unit & integration tests, Ruff static analysis, GitHub Actions CI)
- [x] Slim Docker / Cloud Run packaging (`Dockerfile` with optional `INSTALL_EXTRAS=gcp`, `.dockerignore`, `docker-compose.yml`)
- [x] Complete documentation suite (`README.md`, `docs/architecture.md`, `docs/api.md`, `docs/database.md`, `docs/deployment.md`, `docs/testing.md`, `SECURITY.md`, `CONTRIBUTING.md`)

---

## Upcoming Backlog

- **v1.2 — Free-Tier Alerting & Daily Digests:** Discord/Slack incoming webhook notifications for sync conflicts, low-stock thresholds, and newly drafted products awaiting review.
- **v1.3 — Category Taxonomy Mapping & Media Deduplication:** Custom `categories.yaml` mapping eBay category paths to WooCommerce category IDs and WordPress media hash deduplication.
- **v1.4 — Lightweight Admin Dashboard UI:** Static/HTMX admin dashboard served directly from FastAPI to inspect SKU mappings, approve held duplicates, and review drafted products.
- **v1.5 — PostgreSQL State Backend:** Optional SQLAlchemy/PostgreSQL state store for high-volume multi-replica deployments.

---

## Technical Debt & Known Issues

- **Artifact Registry Free Storage Cap (0.5 GB):** On Google Cloud Always Free, configure an Artifact Registry cleanup policy (`keepCount: 2`) so container images stay well under 500 MB.
- **Initial Bulk Backfill Image Sideloading:** WooCommerce downloads external image URLs synchronously during product creation; set `MAX_PRODUCTS_CREATED_PER_RUN=25` (alongside Cloud Run `--timeout=900` and `WOO_TIMEOUT_SECONDS=60`) so large initial imports complete cleanly in small batches across runs without hitting request timeouts.
- **Legacy vs. Inventory API Split on eBay:** Seller Hub listings use the Trading API (`GetMyeBaySelling` / `GetItem` / `ReviseInventoryStatus`), whereas API-created listings use the Sell Inventory API. Use `EBAY_API_MODE=trading` for pure Seller Hub stores or `hybrid` for mixed catalogs.
