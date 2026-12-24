# Infrastructure, Deployment & $0/Month Free-Tier Runbook

This agent is designed to run at **$0/month** on permanent Always Free cloud tiers or self-hosted hardware with no paid database or idle VM bills.

---

## 1. Obtaining API Credentials

### WooCommerce
1. In WordPress Admin, go to **WooCommerce -> Settings -> Advanced -> REST API -> Add key**.
2. Choose an Administrator/Shop Manager user and **Read/Write** permissions.
3. Copy `Consumer key` (`WOO_CONSUMER_KEY`) and `Consumer secret` (`WOO_CONSUMER_SECRET`).

### eBay Developer Portal (Free)
1. Sign in to [developer.ebay.com](https://developer.ebay.com) and create a Production keyset (`EBAY_CLIENT_ID`, `EBAY_CLIENT_SECRET`).
2. Complete eBay's **Marketplace Account Deletion** requirement under **Alerts & Notifications** (either apply for exemption if not storing buyer PII, or point to your deployed `/webhooks/ebay/notifications` endpoint).
3. Under **User Tokens -> Get a Token from eBay via Your Application -> Add eBay Redirect URL**, create an OAuth-enabled Redirect URL and copy its **RuName**.
4. Run the built-in OAuth helper to obtain your ~18-month User Refresh Token (`EBAY_REFRESH_TOKEN`):
   ```bash
   woo-ebay-sync ebay-auth --ru-name "<YOUR_RUNAME>"
   ```

---

## 2. $0/Month Free-Tier Deployment Options

### Option A (Cloud — $0/mo): Google Cloud Run + Firestore + Cloud Scheduler + Secret Manager

| Service | Always Free Allowance | Expected Usage (Webhooks Primary + 45-Min Reconcile) | Cost |
| --- | --- | --- | --- |
| **Cloud Run** (`--min-instances=0`, `512Mi`, `--cpu-throttling`) | 2M requests, 180,000 vCPU-sec, 360,000 GiB-sec / month | ~960 scheduler ticks + webhooks (~1% of quota) | **$0** |
| **Cloud Firestore (Native, US region)** | 1 GiB storage, 50,000 reads/day, 20,000 writes/day | <10 MB, <1,000 reads/day | **$0** |
| **Cloud Scheduler** | 3 jobs / billing account | 1 job (`every 45 minutes`) for reconciliation only | **$0** |
| **Secret Manager** | 6 active secret versions / month | Exactly 6 secrets (`woo-consumer-key`, `woo-consumer-secret`, `woo-webhook-secret`, `ebay-client-secret`, `ebay-refresh-token`, `admin-api-key`) | **$0** |
| **Artifact Registry + Cloud Build** | 0.5 GB image storage, 2,500 build-min/mo | 1 image (~220 MB) with `keepCount: 2` cleanup policy | **$0** |

> **Free-Tier Guardrails:**
> - Keep `--min-instances=0` and `ENABLE_SCHEDULER=false` so Cloud Run scales to zero between requests.
> - Use `--schedule="every 45 minutes"` (true 45-minute interval, avoiding uneven `*/45 * * * *` cron behavior).
> - Set an Artifact Registry cleanup policy (`keepCount: 2`) to stay under 0.5 GB.
> - Set GCP Billing Budget Alerts (e.g., $10 and $25) for peace of mind.

```bash
export PROJECT_ID="your-gcp-project-id"
export REGION="us-central1"

# 1. Enable APIs & create Firestore Native (US free tier)
gcloud services enable run.googleapis.com firestore.googleapis.com \
  cloudscheduler.googleapis.com artifactregistry.googleapis.com \
  cloudbuild.googleapis.com secretmanager.googleapis.com --project="$PROJECT_ID"
gcloud firestore databases create --project="$PROJECT_ID" --location="$REGION" --type=firestore-native

# 2. Build container WITH optional `gcp` extra (Firestore SDK)
gcloud builds submit --project="$PROJECT_ID" --region="$REGION" \
  --config=- . <<EOF
steps:
  - name: 'gcr.io/cloud-builders/docker'
    args: ['build', '--build-arg', 'INSTALL_EXTRAS=gcp', '-t', '$REGION-docker.pkg.dev/$PROJECT_ID/woo-ebay/sync:latest', '.']
images:
  - '$REGION-docker.pkg.dev/$PROJECT_ID/woo-ebay/sync:latest'
EOF

# 3. Deploy scale-to-zero Cloud Run service (start with DRY_RUN=true!)
gcloud run deploy woo-ebay-sync \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --image="$REGION-docker.pkg.dev/$PROJECT_ID/woo-ebay/sync:latest" \
  --min-instances=0 \
  --max-instances=1 \
  --memory=512Mi \
  --cpu=1 \
  --cpu-throttling \
  --timeout=900 \
  --allow-unauthenticated \
  --set-env-vars="STATE_BACKEND=firestore,FIRESTORE_PROJECT_ID=$PROJECT_ID,ENABLE_SCHEDULER=false,WOO_STORE_URL=https://your-store.example.com,EBAY_API_MODE=hybrid,WOO_NEW_PRODUCT_STATUS=draft,ENABLE_CATALOG_SYNC=true,ENABLE_INVENTORY_SYNC=false,EBAY_READ_ONLY=true,ENABLE_DUPLICATE_GUARD=true,MAX_PRODUCTS_CREATED_PER_RUN=25,DRY_RUN=true" \
  --set-secrets="WOO_CONSUMER_KEY=woo-consumer-key:latest,WOO_CONSUMER_SECRET=woo-consumer-secret:latest,WOO_WEBHOOK_SECRET=woo-webhook-secret:latest,EBAY_CLIENT_SECRET=ebay-client-secret:latest,EBAY_REFRESH_TOKEN=ebay-refresh-token:latest,ADMIN_API_KEY=admin-api-key:latest"

# 4. Create 1 free Cloud Scheduler job (every 45 minutes) for reconciliation only
gcloud scheduler jobs create http woo-ebay-reconcile \
  --project="$PROJECT_ID" \
  --location="$REGION" \
  --schedule="every 45 minutes" \
  --uri="https://<YOUR-CLOUD-RUN-URL>/sync/trigger" \
  --http-method=POST \
  --headers="Content-Type=application/json,X-API-Key=<YOUR_ADMIN_API_KEY>" \
  --message-body='{"mode":"full","trigger_source":"scheduler"}' \
  --attempt-deadline=900s
```

### Option B (Self-Hosted — $0/mo): Docker Compose + SQLite + Cloudflare Tunnel
```bash
cp .env.example .env
# Keep STATE_BACKEND=sqlite and ENABLE_SCHEDULER=true
docker compose up -d --build
```
Expose `http://localhost:8080` over HTTPS with a free Cloudflare Tunnel (`cloudflared`).

---

## 3. Firewall / WAF Allowlisting Note (Cloudflare & WordPress Hosts)
If your WooCommerce store sits behind **Cloudflare WAF / Bot Fight Mode** or a managed WordPress firewall, datacenter IP ranges (such as Google Cloud Run) hitting `/wp-json/wc/v3/*` may receive an `HTTP 403` managed challenge. Add a **WAF Custom Skip Rule** scoped strictly to your authenticated `/wp-json/wc/v3/` REST API path (or allowlist your service's custom header / User-Agent) in your site's Cloudflare or host security panel.

---

## 4. Webhook Registration & Go-Live Checklist
1. Register WooCommerce `order.updated` -> `/webhooks/woocommerce/order` and `product.updated` -> `/webhooks/woocommerce/product` with `WOO_WEBHOOK_SECRET`.
2. Subscribe eBay Trading Platform Notifications (`FixedPriceTransaction`, `ItemSold`) to `/webhooks/ebay/notifications`.
3. Run a full `--dry-run` audit, review held potential duplicates, and optionally import SKU-less links via `woo-ebay-sync import-mappings mappings.csv --live`.
4. Flip `DRY_RUN=false` when ready. To pause live writes instantly at any time, flip `DRY_RUN=true`.
