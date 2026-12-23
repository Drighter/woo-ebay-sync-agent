"""SQLite state store for SKU mappings, baselines, idempotency ledger, and sync runs."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from woo_ebay_sync.models import (
    EbayApiSource,
    ProductKind,
    ProductMapping,
    SyncEventRecord,
    SyncRunSummary,
)

if TYPE_CHECKING:
    from woo_ebay_sync.config import Settings


class StateStoreProtocol(Protocol):
    """Common interface implemented by SQLite StateStore and FirestoreStateStore."""

    def initialize(self) -> None: ...
    def get_mapping_by_sku(self, sku: str) -> ProductMapping | None: ...
    def get_mapping_by_ebay_item(
        self, ebay_item_id: str, ebay_sku: str | None = None
    ) -> ProductMapping | None: ...
    def get_mapping_by_woo_id(
        self, woo_product_id: int, woo_variation_id: int | None = None
    ) -> ProductMapping | None: ...
    def list_mappings(self) -> list[ProductMapping]: ...
    def upsert_mapping(self, mapping: ProductMapping) -> None: ...
    def count_mappings(self) -> int: ...
    def has_event(self, idempotency_key: str) -> bool: ...
    def record_event(self, event: SyncEventRecord) -> bool: ...
    def list_recent_events(self, limit: int = 25) -> list[dict[str, Any]]: ...
    def save_sync_run(self, summary: SyncRunSummary) -> None: ...
    def get_latest_sync_run(self) -> dict[str, Any] | None: ...
    def list_sync_runs(self, limit: int = 10) -> list[dict[str, Any]]: ...
    def get_cached_category_id(self, name: str) -> int | None: ...
    def set_cached_category_id(self, name: str, woo_category_id: int) -> None: ...


def create_state_store(settings: Settings) -> StateStoreProtocol:
    """Instantiate the configured state backend (sqlite or firestore)."""
    if settings.state_backend == "firestore":
        from woo_ebay_sync.firestore_store import FirestoreStateStore

        return FirestoreStateStore(
            project_id=settings.firestore_project_id or None,
            database=settings.firestore_database,
            collection_prefix=settings.firestore_collection_prefix,
        )
    settings.ensure_data_dir()
    return StateStore(settings.database_path)

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS product_mappings (
    sku TEXT PRIMARY KEY,
    woo_product_id INTEGER NOT NULL,
    woo_variation_id INTEGER,
    ebay_item_id TEXT NOT NULL,
    ebay_sku TEXT NOT NULL,
    ebay_offer_id TEXT,
    ebay_api_source TEXT NOT NULL DEFAULT 'trading',
    product_kind TEXT NOT NULL DEFAULT 'simple',
    last_synced_qty INTEGER,
    last_woo_qty INTEGER,
    last_ebay_qty INTEGER,
    last_synced_at TEXT,
    last_pushed_to_woo_at TEXT,
    last_pushed_to_ebay_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mappings_ebay_item_id ON product_mappings(ebay_item_id);
CREATE INDEX IF NOT EXISTS idx_mappings_woo_ids ON product_mappings(woo_product_id, woo_variation_id);
CREATE INDEX IF NOT EXISTS idx_mappings_ebay_sku ON product_mappings(ebay_sku);

CREATE TABLE IF NOT EXISTS inventory_events (
    idempotency_key TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    event_type TEXT NOT NULL,
    sku TEXT,
    delta INTEGER,
    before_qty INTEGER,
    after_qty INTEGER,
    status TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_sku_created ON inventory_events(sku, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_events_created ON inventory_events(created_at DESC);

CREATE TABLE IF NOT EXISTS sync_runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    dry_run INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    summary_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_sync_runs_started ON sync_runs(started_at DESC);

CREATE TABLE IF NOT EXISTS category_cache (
    name_normalized TEXT PRIMARY KEY,
    original_name TEXT NOT NULL,
    woo_category_id INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def _dt_to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.isoformat()


def _iso_to_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value)


def _utc_iso() -> str:
    return datetime.now(UTC).isoformat()


class StateStore:
    """Thread-safe SQLite repository backing the sync agent."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def initialize(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    # ------------------------------------------------------------------
    # Product mappings
    # ------------------------------------------------------------------
    @staticmethod
    def _row_to_mapping(row: sqlite3.Row) -> ProductMapping:
        return ProductMapping(
            sku=row["sku"],
            woo_product_id=row["woo_product_id"],
            woo_variation_id=row["woo_variation_id"],
            ebay_item_id=row["ebay_item_id"],
            ebay_sku=row["ebay_sku"],
            ebay_offer_id=row["ebay_offer_id"],
            ebay_api_source=EbayApiSource(row["ebay_api_source"]),
            product_kind=ProductKind(row["product_kind"]),
            last_synced_qty=row["last_synced_qty"],
            last_woo_qty=row["last_woo_qty"],
            last_ebay_qty=row["last_ebay_qty"],
            last_synced_at=_iso_to_dt(row["last_synced_at"]),
            last_pushed_to_woo_at=_iso_to_dt(row["last_pushed_to_woo_at"]),
            last_pushed_to_ebay_at=_iso_to_dt(row["last_pushed_to_ebay_at"]),
        )

    def get_mapping_by_sku(self, sku: str) -> ProductMapping | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM product_mappings WHERE sku = ? OR ebay_sku = ? LIMIT 1",
                (sku, sku),
            ).fetchone()
            return self._row_to_mapping(row) if row else None

    def get_mapping_by_ebay_item(
        self, ebay_item_id: str, ebay_sku: str | None = None
    ) -> ProductMapping | None:
        with self._connect() as conn:
            if ebay_sku:
                row = conn.execute(
                    """
                    SELECT * FROM product_mappings
                    WHERE ebay_item_id = ? AND ebay_sku = ?
                    LIMIT 1
                    """,
                    (ebay_item_id, ebay_sku),
                ).fetchone()
                if row:
                    return self._row_to_mapping(row)
            row = conn.execute(
                "SELECT * FROM product_mappings WHERE ebay_item_id = ? LIMIT 1",
                (ebay_item_id,),
            ).fetchone()
            return self._row_to_mapping(row) if row else None

    def get_mapping_by_woo_id(
        self, woo_product_id: int, woo_variation_id: int | None = None
    ) -> ProductMapping | None:
        with self._connect() as conn:
            if woo_variation_id is None:
                row = conn.execute(
                    """
                    SELECT * FROM product_mappings
                    WHERE woo_product_id = ? AND woo_variation_id IS NULL
                    LIMIT 1
                    """,
                    (woo_product_id,),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT * FROM product_mappings
                    WHERE woo_product_id = ? AND woo_variation_id = ?
                    LIMIT 1
                    """,
                    (woo_product_id, woo_variation_id),
                ).fetchone()
            return self._row_to_mapping(row) if row else None

    def list_mappings(self) -> list[ProductMapping]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM product_mappings ORDER BY sku ASC").fetchall()
            return [self._row_to_mapping(r) for r in rows]

    def upsert_mapping(self, mapping: ProductMapping) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO product_mappings (
                    sku, woo_product_id, woo_variation_id, ebay_item_id, ebay_sku,
                    ebay_offer_id, ebay_api_source, product_kind,
                    last_synced_qty, last_woo_qty, last_ebay_qty,
                    last_synced_at, last_pushed_to_woo_at, last_pushed_to_ebay_at,
                    updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(sku) DO UPDATE SET
                    woo_product_id = excluded.woo_product_id,
                    woo_variation_id = excluded.woo_variation_id,
                    ebay_item_id = excluded.ebay_item_id,
                    ebay_sku = excluded.ebay_sku,
                    ebay_offer_id = excluded.ebay_offer_id,
                    ebay_api_source = excluded.ebay_api_source,
                    product_kind = excluded.product_kind,
                    last_synced_qty = excluded.last_synced_qty,
                    last_woo_qty = excluded.last_woo_qty,
                    last_ebay_qty = excluded.last_ebay_qty,
                    last_synced_at = excluded.last_synced_at,
                    last_pushed_to_woo_at = COALESCE(
                        excluded.last_pushed_to_woo_at, product_mappings.last_pushed_to_woo_at
                    ),
                    last_pushed_to_ebay_at = COALESCE(
                        excluded.last_pushed_to_ebay_at, product_mappings.last_pushed_to_ebay_at
                    ),
                    updated_at = excluded.updated_at
                """,
                (
                    mapping.sku,
                    mapping.woo_product_id,
                    mapping.woo_variation_id,
                    mapping.ebay_item_id,
                    mapping.ebay_sku,
                    mapping.ebay_offer_id,
                    mapping.ebay_api_source.value,
                    mapping.product_kind.value,
                    mapping.last_synced_qty,
                    mapping.last_woo_qty,
                    mapping.last_ebay_qty,
                    _dt_to_iso(mapping.last_synced_at),
                    _dt_to_iso(mapping.last_pushed_to_woo_at),
                    _dt_to_iso(mapping.last_pushed_to_ebay_at),
                    _utc_iso(),
                ),
            )

    def count_mappings(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM product_mappings").fetchone()
            return int(row["cnt"]) if row else 0

    # ------------------------------------------------------------------
    # Idempotency & inventory event ledger
    # ------------------------------------------------------------------
    def has_event(self, idempotency_key: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM inventory_events WHERE idempotency_key = ? LIMIT 1",
                (idempotency_key,),
            ).fetchone()
            return row is not None

    def record_event(self, event: SyncEventRecord) -> bool:
        """Insert event if idempotency_key is unseen. Returns True if inserted."""
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO inventory_events (
                    idempotency_key, source, event_type, sku, delta,
                    before_qty, after_qty, status, details_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.idempotency_key,
                    event.source,
                    event.event_type,
                    event.sku,
                    event.delta,
                    event.before_qty,
                    event.after_qty,
                    event.status,
                    json.dumps(event.details, default=str),
                    _dt_to_iso(event.created_at) or _utc_iso(),
                ),
            )
            return cursor.rowcount > 0

    def list_recent_events(self, limit: int = 25) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM inventory_events
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            result: list[dict[str, Any]] = []
            for row in rows:
                item = dict(row)
                item["details"] = json.loads(item.pop("details_json") or "{}")
                result.append(item)
            return result

    # ------------------------------------------------------------------
    # Sync runs
    # ------------------------------------------------------------------
    def save_sync_run(self, summary: SyncRunSummary) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO sync_runs (
                    run_id, mode, dry_run, started_at, finished_at, status, summary_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    finished_at = excluded.finished_at,
                    status = excluded.status,
                    summary_json = excluded.summary_json
                """,
                (
                    summary.run_id,
                    summary.mode,
                    1 if summary.dry_run else 0,
                    _dt_to_iso(summary.started_at) or _utc_iso(),
                    _dt_to_iso(summary.finished_at),
                    summary.status,
                    summary.model_dump_json(),
                ),
            )

    def get_latest_sync_run(self) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT summary_json FROM sync_runs ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            return json.loads(row["summary_json"]) if row else None

    def list_sync_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT summary_json FROM sync_runs ORDER BY started_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [json.loads(r["summary_json"]) for r in rows]

    # ------------------------------------------------------------------
    # Category cache
    # ------------------------------------------------------------------
    def get_cached_category_id(self, name: str) -> int | None:
        normalized = name.strip().lower()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT woo_category_id FROM category_cache WHERE name_normalized = ?",
                (normalized,),
            ).fetchone()
            return int(row["woo_category_id"]) if row else None

    def set_cached_category_id(self, name: str, woo_category_id: int) -> None:
        normalized = name.strip().lower()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO category_cache (name_normalized, original_name, woo_category_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(name_normalized) DO UPDATE SET
                    woo_category_id = excluded.woo_category_id,
                    updated_at = excluded.updated_at
                """,
                (normalized, name.strip(), woo_category_id, _utc_iso()),
            )
