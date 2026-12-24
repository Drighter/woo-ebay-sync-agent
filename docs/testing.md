# Testing & Verification Guide

## Running the Automated Test Suite

```bash
# Run full pytest suite
pytest -v

# Run Ruff static analysis
ruff check src tests
```

---

## Test Coverage Matrix

| Test Module | Scope | Scenarios Verified |
| --- | --- | --- |
| `tests/test_reconciliation.py` | Pure three-way delta math | Initial match & mismatch (`min`/`max`/`woo`/`ebay`), single-sided Woo->eBay & eBay->Woo updates, concurrent sales delta combination, zero clamping, mixed sale + restock, identical restock (no double counting), diverging restock conflicts, echo suppression window |
| `tests/test_catalog_and_clients.py` | Payload builders, OAuth & crypto, HTTP clients | WooCommerce HMAC-SHA256 verification, eBay SHA-256 challenge hash, eBay OAuth helper & placeholder validation, simple & multi-variation `draft` payload builders, Trading API XML (`ReviseInventoryStatus`, `ReviseFixedPriceItem` SKU-less variation fallback, `EbayOutOfStockControlError`) & Inventory API REST mocks |
| `tests/test_sync_service.py` | End-to-end sync engine | `DRY_RUN=true` zero-mutation guarantee, `EBAY_READ_ONLY=true` catalog-only lock, `(ebay_item_id, sku)` generic variation SKU collision isolation, simple & multi-variation `draft` creation, `MAX_PRODUCTS_CREATED_PER_RUN` batch capping across sequential runs, `EbayOutOfStockControlError` graceful conflict logging, concurrent sales reconciliation, WooCommerce order deduct/duplicate-guard/cancel-restore, eBay order notification idempotency, product webhook echo suppression, targeted single-SKU sync asserting zero full catalog scans |
| `tests/test_server.py` | FastAPI HTTP & webhook layer | `/health`, `/status`, `/sync/trigger`, `/sync/sku` auth & zero-full-scan guarantee, WooCommerce ping & HMAC verification, eBay `GET` challenge, Account Deletion JSON & Trading SOAP `FixedPriceTransaction` XML |
| `tests/test_firestore_store.py` | Free-tier Firestore state backend | Mapping lookups (including SKUs containing `/`), atomic idempotent event creation, sync run persistence, normalized category cache |
| `tests/test_dedup_and_mapping_import.py` | Duplicate Guard & CSV mapping importer | Size-tag separation (`SMALL`/`MEDIUM`/`LARGE`/`XL`), catching pack-size eBay listings against WooCommerce variable products, SKU-less CSV mapping import (`dry_run` & live), holding duplicates without creating drafts |

---

## Continuous Integration (GitHub Actions)

Every push and pull request targeting `main` runs [.github/workflows/ci.yml](../.github/workflows/ci.yml) (`ruff check src tests` + `pytest -v` on Python 3.12).
