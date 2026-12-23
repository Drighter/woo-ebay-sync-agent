"""Google Cloud Firestore state backend for $0/month scale-to-zero Cloud Run deployments."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from woo_ebay_sync.models import (
    EbayApiSource,
    ProductKind,
    ProductMapping,
    SyncEventRecord,
    SyncRunSummary,
)


def _doc_id(raw_key: str) -> str:
    """Create a Firestore-safe document ID (no `/` characters, <= 1500 bytes)."""
    safe = raw_key.strip()
    if safe and "/" not in safe and not safe.startswith("__") and len(safe.encode()) <= 200:
        return safe
    return hashlib.sha256(safe.encode()).hexdigest()


def _dt_to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat()


def _iso_to_dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(value))


def _utc_iso() -> str:
    return datetime.now(UTC).isoformat()


class FirestoreStateStore:
    """Firestore-backed repository matching the SQLite StateStore interface.

    Designed to stay comfortably within Google Cloud Firestore's Always Free tier
    (1 GiB storage, 50,000 reads/day, 20,000 writes/day) on scale-to-zero Cloud Run.
    """

    def __init__(
        self,
        *,
        project_id: str | None = None,
        database: str = "(default)",
        collection_prefix: str = "woo_ebay_sync_",
        client: Any | None = None,
    ) -> None:
        if client is not None:
            self._db = client
        else:
            try:
                from google.cloud import firestore  # type: ignore[import-untyped]
            except ImportError as exc:
                raise RuntimeError(
                    "Firestore backend requires optional GCP dependencies. "
                    "Install with: pip install '.[gcp]'"
                ) from exc
            self._db = firestore.Client(project=project_id or None, database=database)

        self._mappings = self._db.collection(f"{collection_prefix}product_mappings")
        self._events = self._db.collection(f"{collection_prefix}inventory_events")
        self._runs = self._db.collection(f"{collection_prefix}sync_runs")
        self._categories = self._db.collection(f"{collection_prefix}category_cache")

    def initialize(self) -> None:
        """No-op for schemaless Firestore collections."""

    # ------------------------------------------------------------------
    # Product mappings
    # ------------------------------------------------------------------
    @staticmethod
    def _dict_to_mapping(data: dict[str, Any]) -> ProductMapping:
        return ProductMapping(
            sku=str(data["sku"]),
            woo_product_id=int(data["woo_product_id"]),
            woo_variation_id=(
                int(data["woo_variation_id"]) if data.get("woo_variation_id") is not None else None
            ),
            ebay_item_id=str(data["ebay_item_id"]),
            ebay_sku=str(data["ebay_sku"]),
            ebay_offer_id=data.get("ebay_offer_id"),
            ebay_api_source=EbayApiSource(data.get("ebay_api_source", "trading")),
            product_kind=ProductKind(data.get("product_kind", "simple")),
            last_synced_qty=data.get("last_synced_qty"),
            last_woo_qty=data.get("last_woo_qty"),
            last_ebay_qty=data.get("last_ebay_qty"),
            last_synced_at=_iso_to_dt(data.get("last_synced_at")),
            last_pushed_to_woo_at=_iso_to_dt(data.get("last_pushed_to_woo_at")),
            last_pushed_to_ebay_at=_iso_to_dt(data.get("last_pushed_to_ebay_at")),
        )

    def get_mapping_by_sku(self, sku: str) -> ProductMapping | None:
        snap = self._mappings.document(_doc_id(sku)).get()
        if snap.exists:
            return self._dict_to_mapping(snap.to_dict())
        for doc in self._mappings.where("ebay_sku", "==", sku).limit(1).stream():
            return self._dict_to_mapping(doc.to_dict())
        return None

    def get_mapping_by_ebay_item(
        self, ebay_item_id: str, ebay_sku: str | None = None
    ) -> ProductMapping | None:
        docs = list(self._mappings.where("ebay_item_id", "==", ebay_item_id).stream())
        if ebay_sku:
            for doc in docs:
                data = doc.to_dict()
                if data.get("ebay_sku") == ebay_sku:
                    return self._dict_to_mapping(data)
        return self._dict_to_mapping(docs[0].to_dict()) if docs else None

    def get_mapping_by_woo_id(
        self, woo_product_id: int, woo_variation_id: int | None = None
    ) -> ProductMapping | None:
        for doc in self._mappings.where("woo_product_id", "==", woo_product_id).stream():
            data = doc.to_dict()
            if data.get("woo_variation_id") == woo_variation_id:
                return self._dict_to_mapping(data)
        return None

    def list_mappings(self) -> list[ProductMapping]:
        items = [self._dict_to_mapping(doc.to_dict()) for doc in self._mappings.stream()]
        items.sort(key=lambda m: m.sku)
        return items

    def upsert_mapping(self, mapping: ProductMapping) -> None:
        doc_ref = self._mappings.document(_doc_id(mapping.sku))
        existing_snap = doc_ref.get()
        existing = existing_snap.to_dict() if existing_snap.exists else {}

        payload = {
            "sku": mapping.sku,
            "woo_product_id": mapping.woo_product_id,
            "woo_variation_id": mapping.woo_variation_id,
            "ebay_item_id": mapping.ebay_item_id,
            "ebay_sku": mapping.ebay_sku,
            "ebay_offer_id": mapping.ebay_offer_id,
            "ebay_api_source": mapping.ebay_api_source.value,
            "product_kind": mapping.product_kind.value,
            "last_synced_qty": mapping.last_synced_qty,
            "last_woo_qty": mapping.last_woo_qty,
            "last_ebay_qty": mapping.last_ebay_qty,
            "last_synced_at": _dt_to_iso(mapping.last_synced_at),
            "last_pushed_to_woo_at": (
                _dt_to_iso(mapping.last_pushed_to_woo_at) or existing.get("last_pushed_to_woo_at")
            ),
            "last_pushed_to_ebay_at": (
                _dt_to_iso(mapping.last_pushed_to_ebay_at) or existing.get("last_pushed_to_ebay_at")
            ),
            "updated_at": _utc_iso(),
        }
        doc_ref.set(payload)

    def count_mappings(self) -> int:
        return sum(1 for _ in self._mappings.stream())

    # ------------------------------------------------------------------
    # Idempotency & inventory event ledger
    # ------------------------------------------------------------------
    def has_event(self, idempotency_key: str) -> bool:
        return bool(self._events.document(_doc_id(idempotency_key)).get().exists)

    def record_event(self, event: SyncEventRecord) -> bool:
        doc_ref = self._events.document(_doc_id(event.idempotency_key))
        payload = {
            "idempotency_key": event.idempotency_key,
            "source": event.source,
            "event_type": event.event_type,
            "sku": event.sku,
            "delta": event.delta,
            "before_qty": event.before_qty,
            "after_qty": event.after_qty,
            "status": event.status,
            "details": json.loads(json.dumps(event.details, default=str)),
            "created_at": _dt_to_iso(event.created_at) or _utc_iso(),
        }
        try:
            doc_ref.create(payload)
            return True
        except Exception as exc:
            if "AlreadyExists" in type(exc).__name__ or "already exists" in str(exc).lower():
                return False
            raise

    def list_recent_events(self, limit: int = 25) -> list[dict[str, Any]]:
        rows = [doc.to_dict() for doc in self._events.stream()]
        rows.sort(key=lambda r: str(r.get("created_at") or ""), reverse=True)
        return rows[:limit]

    # ------------------------------------------------------------------
    # Sync runs
    # ------------------------------------------------------------------
    def save_sync_run(self, summary: SyncRunSummary) -> None:
        self._runs.document(_doc_id(summary.run_id)).set(
            {
                "run_id": summary.run_id,
                "mode": summary.mode,
                "dry_run": summary.dry_run,
                "started_at": _dt_to_iso(summary.started_at) or _utc_iso(),
                "finished_at": _dt_to_iso(summary.finished_at),
                "status": summary.status,
                "summary": summary.model_dump(mode="json"),
            }
        )

    def get_latest_sync_run(self) -> dict[str, Any] | None:
        runs = self.list_sync_runs(limit=1)
        return runs[0] if runs else None

    def list_sync_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        rows = [doc.to_dict() for doc in self._runs.stream()]
        rows.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
        return [r["summary"] for r in rows[:limit] if "summary" in r]

    # ------------------------------------------------------------------
    # Category cache
    # ------------------------------------------------------------------
    def get_cached_category_id(self, name: str) -> int | None:
        normalized = name.strip().lower()
        snap = self._categories.document(_doc_id(normalized)).get()
        if not snap.exists:
            return None
        return int(snap.to_dict()["woo_category_id"])

    def set_cached_category_id(self, name: str, woo_category_id: int) -> None:
        normalized = name.strip().lower()
        self._categories.document(_doc_id(normalized)).set(
            {
                "name_normalized": normalized,
                "original_name": name.strip(),
                "woo_category_id": woo_category_id,
                "updated_at": _utc_iso(),
            }
        )
