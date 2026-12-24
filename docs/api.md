# API & Webhook Contract Specification

Base URL (local): `http://localhost:8080`
Base URL (production example): `https://sync.example.com`

---

## Authentication

| Endpoint Group | Mechanism | Header / Parameter |
| --- | --- | --- |
| `GET /health` | Public (unauthenticated) | — |
| `GET /status`, `GET /audit`, `POST /sync/trigger`, `POST /sync/sku` | Shared API Key (`ADMIN_API_KEY`) | `X-API-Key: <ADMIN_API_KEY>` |
| `POST /webhooks/woocommerce/*` | WooCommerce Base64 HMAC-SHA256 (`WOO_WEBHOOK_SECRET`) | `X-WC-Webhook-Signature` |
| `GET /webhooks/ebay/notifications` | eBay SHA-256 Challenge Hash (`EBAY_VERIFICATION_TOKEN` + `EBAY_NOTIFICATION_ENDPOINT`) | Query `?challenge_code=...` |
| `POST /webhooks/ebay/notifications` | eBay Commerce Notification / Trading Platform Notification | JSON or `text/xml` |

---

## Operational Endpoints

### `GET /health`
Liveness and readiness probe for Docker / Cloud Run.

```json
{
  "status": "ok",
  "dry_run": true,
  "mapped_skus": 42
}
```

### `GET /status`
Returns current mapping count, latest sync run report, and the 20 most recent audit events.

- **Headers:** `X-API-Key: <ADMIN_API_KEY>`
- **Errors:** `401 Unauthorized` when `X-API-Key` is missing or invalid.

### `GET /audit`
Returns the persistent audit trail of every change applied by the sync agent (created products, added variations, created categories, stock updates, and conflicts). Non-mutating `potential_duplicate_held` notices are excluded by default unless `include_held=true` is passed.

- **Headers:** `X-API-Key: <ADMIN_API_KEY>`
- **Query Parameters:** `limit` (`1–500`, default `100`), `event_type` (optional), `include_held` (default `false`)
- **Errors:** `401 Unauthorized` when `X-API-Key` is missing or invalid.

### `POST /sync/trigger`
Triggers a full serialized reconciliation run. **Intended for Cloud Scheduler (`every 45 minutes`) or explicit manual triggers** — incoming sale webhooks never invoke full syncs.

- **Headers:** `X-API-Key: <ADMIN_API_KEY>`
- **Request Body (optional):**
```json
{
  "mode": "full",
  "trigger_source": "scheduler",
  "dry_run": false
}
```
  - `mode`: `"full"` (default) | `"inventory"` | `"catalog"`
  - `trigger_source`: `"scheduler"` (default) | `"manual"`
  - `dry_run`: `true` | `false` | `null` (inherits `DRY_RUN` env var)
- **Response `200 OK`:** Full `SyncRunSummary` JSON payload including `duplicates_held`, `planned_actions`, and `errors`.

### `POST /sync/sku`
Performs a **targeted single-SKU inventory reconciliation** without scanning either platform's catalog.

- **Headers:** `X-API-Key: <ADMIN_API_KEY>`
- **Request Body:**
```json
{
  "sku": "ITEM-HARNESS-RED-S",
  "ebay_item_id": "200000000001",
  "dry_run": false
}
```

---

## Webhook Endpoints

### `POST /webhooks/woocommerce/order`
Receives WooCommerce `order.updated` / `order.created` webhooks.

- **Ping Handling:** Responds `200 OK` (`{"status": "pong"}`) to WooCommerce's initial `webhook_id=...` registration ping.
- **Signature Verification:** Validates `X-WC-Webhook-Signature` against `WOO_WEBHOOK_SECRET` (`401 Unauthorized` on mismatch).
- **Stock Delta Rules:**
  - `processing`, `completed`, `on-hold`: deducts line-item quantities on eBay once per order (`woo:order:{id}:deduct`).
  - `cancelled`, `refunded`: restores line-item quantities on eBay once (`woo:order:{id}:restore`) only if previously deducted.

### `POST /webhooks/woocommerce/product`
Receives WooCommerce `product.updated` webhooks for manual admin stock edits. Ignored within `ECHO_SUPPRESSION_SECONDS` after an eBay->WooCommerce push or when `stock_quantity == last_synced_qty`.

### `GET /webhooks/ebay/notifications`
Responds to eBay's endpoint verification handshake (`?challenge_code=...`) with `{"challengeResponse": "<sha256(challenge_code + EBAY_VERIFICATION_TOKEN + EBAY_NOTIFICATION_ENDPOINT)>"}`.

### `POST /webhooks/ebay/notifications`
Receives eBay notifications in either:
1. **JSON (Commerce Notification API):** `MARKETPLACE_ACCOUNT_DELETION` (acknowledged `200 OK`) and order sale events with `lineItems`.
2. **XML (Trading API Platform Notifications / SOAP):** `FixedPriceTransaction`, `ItemSold`, `EndOfAuction` — extracts `TransactionID`, `ItemID`, `SKU`, and `QuantityPurchased`, and deducts stock in WooCommerce idempotently.
