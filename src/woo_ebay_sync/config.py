"""Application configuration loaded from environment variables and `.env`."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed configuration for the Woo-eBay sync agent."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # --- Runtime & Safety ---
    dry_run: bool = Field(default=True, description="Preview actions without mutating remote stores")
    log_level: str = Field(default="INFO")
    log_format: Literal["console", "json"] = Field(default="console")
    data_dir: Path = Field(default=Path("./data"))
    state_backend: Literal["sqlite", "firestore"] = Field(
        default="sqlite",
        description="sqlite (local/Docker/VPS) or firestore (GCP Free Tier scale-to-zero Cloud Run)",
    )
    database_path: Path = Field(default=Path("./data/sync_state.db"))
    firestore_project_id: str = Field(
        default="",
        description="GCP Project ID for Firestore (auto-detected on Cloud Run if empty)",
    )
    firestore_database: str = Field(default="(default)")
    firestore_collection_prefix: str = Field(default="woo_ebay_sync_")

    # --- Sync Behavior ---
    enable_scheduler: bool = Field(
        default=True,
        description="Run in-process polling loop (set false on scale-to-zero Cloud Run using Cloud Scheduler)",
    )
    sync_interval_seconds: int = Field(
        default=2700,
        ge=15,
        description="Reconciliation interval in seconds (default 2700 = 45 minutes)",
    )
    woo_new_product_status: Literal["draft", "publish", "pending"] = Field(default="draft")
    initial_conflict_strategy: Literal["min", "max", "ebay", "woo"] = Field(default="min")
    concurrent_restock_strategy: Literal["min", "max", "ebay", "woo"] = Field(default="min")
    echo_suppression_seconds: int = Field(default=30, ge=0, le=600)
    enable_catalog_sync: bool = Field(default=True)
    enable_inventory_sync: bool = Field(default=True)
    ebay_read_only: bool = Field(
        default=False,
        description="Hard safety lock: block ALL write calls to eBay APIs (use with ENABLE_INVENTORY_SYNC=false for catalog-only eBay -> WooCommerce imports)",
    )
    enable_duplicate_guard: bool = Field(
        default=True,
        description="Hold likely duplicate eBay listings for review instead of creating duplicate Woo drafts",
    )
    duplicate_guard_threshold: float = Field(default=0.58, ge=0.0, le=1.0)
    max_products_created_per_run: int = Field(
        default=0,
        ge=0,
        description="Max new WooCommerce draft products created per sync run (0 = unlimited; use e.g. 25 on Cloud Run)",
    )

    # --- HTTP Server & Security ---
    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8080, ge=1, le=65535)
    admin_api_key: str = Field(default="")

    # --- WooCommerce ---
    woo_store_url: str = Field(default="https://your-store.example.com")
    woo_consumer_key: str = Field(default="")
    woo_consumer_secret: str = Field(default="")
    woo_webhook_secret: str = Field(default="")
    woo_timeout_seconds: float = Field(default=60.0, gt=0)
    woo_per_page: int = Field(default=100, ge=1, le=100)
    woo_concurrency: int = Field(default=2, ge=1, le=10)

    # --- eBay ---
    ebay_environment: Literal["production", "sandbox"] = Field(default="production")
    ebay_api_mode: Literal["hybrid", "trading", "inventory"] = Field(default="hybrid")
    ebay_marketplace_id: str = Field(default="EBAY_US")
    ebay_site_id: str = Field(default="0")
    ebay_client_id: str = Field(default="")
    ebay_client_secret: str = Field(default="")
    ebay_refresh_token: str = Field(default="")
    ebay_access_token: str = Field(default="")
    ebay_verification_token: str = Field(default="")
    ebay_notification_endpoint: str = Field(default="")
    ebay_timeout_seconds: float = Field(default=45.0, gt=0)
    ebay_trading_concurrency: int = Field(default=8, ge=1, le=20)

    @field_validator("woo_store_url")
    @classmethod
    def _strip_trailing_slash(cls, value: str) -> str:
        return value.rstrip("/")

    @property
    def ebay_api_base_url(self) -> str:
        if self.ebay_environment == "sandbox":
            return "https://api.sandbox.ebay.com"
        return "https://api.ebay.com"

    @property
    def ebay_trading_url(self) -> str:
        if self.ebay_environment == "sandbox":
            return "https://api.sandbox.ebay.com/ws/api.dll"
        return "https://api.ebay.com/ws/api.dll"

    @property
    def ebay_oauth_token_url(self) -> str:
        return f"{self.ebay_api_base_url}/identity/v1/oauth2/token"

    def ensure_data_dir(self) -> None:
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def validate_remote_credentials(self) -> list[str]:
        """Return list of missing or placeholder credentials for live API execution."""
        def _is_unset(val: str) -> bool:
            v = val.strip()
            if not v:
                return True
            lower = v.lower()
            return (
                lower.startswith("ck_xxxx")
                or lower.startswith("cs_xxxx")
                or "your-ebay" in lower
                or "change-me" in lower
            )

        missing: list[str] = []
        if not self.woo_store_url:
            missing.append("WOO_STORE_URL")
        if _is_unset(self.woo_consumer_key):
            missing.append("WOO_CONSUMER_KEY")
        if _is_unset(self.woo_consumer_secret):
            missing.append("WOO_CONSUMER_SECRET")
        if _is_unset(self.ebay_access_token):
            if _is_unset(self.ebay_client_id):
                missing.append("EBAY_CLIENT_ID")
            if _is_unset(self.ebay_client_secret):
                missing.append("EBAY_CLIENT_SECRET")
            if _is_unset(self.ebay_refresh_token):
                missing.append("EBAY_REFRESH_TOKEN")
        return missing
