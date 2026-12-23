# WooCommerce <-> eBay Sync Agent

A production-ready, **$0/month free-tier** Python synchronization agent that keeps **WooCommerce** products and **eBay** store listings continuously in sync.

## Features

- **Webhooks Primary + Targeted Single-SKU Sync:** Incoming WooCommerce order/product webhooks and eBay sale notifications (`FixedPriceTransaction`, `ItemSold`) update **only the affected SKU** immediately without scanning full catalogs (also available via `POST /sync/sku` and `woo-ebay-sync sync-sku <SKU>`).
- **Scheduled Full Reconciliation (Every 45 Minutes):** Cloud Scheduler (`every 45 minutes`) runs full catalog & inventory reconciliation to catch missed webhooks, resolve concurrent-sale drift using three-way delta math, and import genuinely missing eBay listings into WooCommerce as **`draft`** products.
- **Size-Aware Duplicate Guard (`ENABLE_DUPLICATE_GUARD=true`):** Prevents flooding WooCommerce with duplicates when eBay listings lack Custom Label SKUs or split pack sizes across multiple listings — while keeping distinct sizes (`XS`, `SMALL`, `MEDIUM`, `LARGE`, `XL`) separate.
- **SKU-Less CSV Mapping Importer (`woo-ebay-sync import-mappings`):** Link existing WooCommerce products and individual variations directly to eBay `ItemID`s without manually editing eBay Custom Labels.
- **Hybrid eBay API Support (`trading` + `inventory`):** Works seamlessly with both legacy Seller Hub listings (**Trading API XML** with bounded async concurrency) and modern **Sell Inventory API REST** listings, plus built-in OAuth 2.0 helper (`woo-ebay-sync ebay-auth`).
- **$0/Month Always-Free Ready:** Runs scale-to-zero on **Google Cloud Run (`--min-instances=0`) + Firestore Native + Cloud Scheduler + Secret Manager (6 free secrets)**, or self-hosted via **Docker Compose + SQLite WAL + Cloudflare Tunnel**.
- **Safe Dry-Run & Instant Kill Switch:** Defaults to `DRY_RUN=true` so you can preview every planned creation, duplicate hold, and stock update before writing to either store.

---

## Quick Start

### Prerequisites
- Python 3.11+
- WooCommerce REST API v3 Read/Write credentials
- eBay Developer App credentials (`Client ID`, `Client Secret`, OAuth User Refresh Token)

### Local Setup

```bash
# 1. Create virtual environment and install dependencies
python -m venv .venv
# Windows: .\.venv\Scripts\pip install -e ".[dev]"
# macOS/Linux: .venv/bin/pip install -e ".[dev]"

# 2. Configure environment variables
cp .env.example .env
# Edit .env with your WooCommerce and eBay credentials (never commit .env!)

# 3. Generate your 18-month eBay OAuth Refresh Token (optional CLI helper)
woo-ebay-sync ebay-auth --ru-name "<YOUR_EBAY_RUNAME>" --write-env

# 4. Verify configuration and initialize local SQLite state DB
woo-ebay-sync verify-config
woo-ebay-sync init-db
```

### CLI Commands

```bash
# Preview a full sync safely without modifying WooCommerce or eBay
woo-ebay-sync sync --mode full --dry-run

# Import approved SKU-less WooCommerce <-> eBay mappings from CSV
woo-ebay-sync import-mappings mappings.csv --dry-run
woo-ebay-sync import-mappings mappings.csv --live

# Reconcile a single SKU immediately without scanning full catalogs
woo-ebay-sync sync-sku SKU-001 --dry-run

# Execute a live one-shot sync (ideal for cron or Cloud Run Jobs)
woo-ebay-sync sync --mode full --live

# Start the FastAPI webhook & operations server
woo-ebay-sync serve

# Inspect local state, mapped SKU count, latest run, and recent audit events
woo-ebay-sync status
```

### Running with Docker

```bash
docker compose up -d --build
curl http://localhost:8080/health
```

---

## Project Layout

```text
├── src/woo_ebay_sync/
│   ├── config.py              # Typed Pydantic Settings (.env / environment)
│   ├── models.py              # Normalized eBay & WooCommerce domain models
│   ├── state_store.py         # SQLite WAL backend + StateStoreProtocol factory
│   ├── firestore_store.py     # Google Cloud Firestore Always Free backend
│   ├── clients/
│   │   ├── woocommerce.py     # Async WooCommerce REST v3 client + HMAC verifier
│   │   └── ebay.py            # Async eBay OAuth2 + Trading XML + Inventory REST client
│   ├── engine/
│   │   ├── reconciliation.py  # Pure 3-way delta math, conflict rules, echo suppression
│   │   ├── dedup.py           # Size-aware fuzzy Duplicate Guard
│   │   ├── mapping_import.py  # SKU-less CSV mapping importer
│   │   ├── catalog.py         # eBay -> WooCommerce simple & variable draft mapper
│   │   └── sync_service.py    # Serialized orchestrator for full sync & webhooks
│   ├── server.py              # FastAPI webhook server, ops API, optional scheduler
│   └── cli.py                 # Typer CLI
├── tests/                     # Automated pytest suite (29 unit & integration tests)
├── docs/                      # Architecture, API, Database, Deployment & Testing docs
├── Dockerfile                 # Slim container with optional `--build-arg INSTALL_EXTRAS=gcp`
├── docker-compose.yml
├── ROADMAP.md
├── LICENSE                    # MIT
└── .github/workflows/ci.yml   # GitHub Actions CI (Ruff + pytest)
```

---

## Documentation

- **[ROADMAP.md](ROADMAP.md)** — Vision, released milestones, upcoming backlog, and known trade-offs.
- **[docs/architecture.md](docs/architecture.md)** — Component diagrams, three-way delta sync algorithm, Duplicate Guard, and ADRs.
- **[docs/api.md](docs/api.md)** — Webhook endpoints, HMAC & API key auth, payload schemas, and status codes.
- **[docs/database.md](docs/database.md)** — SQLite WAL and Firestore Free Tier schemas, indexes, and idempotency keys.
- **[docs/deployment.md](docs/deployment.md)** — Step-by-step \$0/month Cloud Run + Firestore + 45-min Scheduler guide, Docker + Cloudflare Tunnel, and webhook registration runbooks.
- **[docs/testing.md](docs/testing.md)** — Test matrix, CI setup, and safe dry-run go-live checklist.
- **[SECURITY.md](SECURITY.md)** & **[CONTRIBUTING.md](CONTRIBUTING.md)** — Secret hygiene and contribution workflow.
