"""Unit tests for the FirestoreStateStore free-tier backend using an in-memory mock client."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from woo_ebay_sync.firestore_store import FirestoreStateStore
from woo_ebay_sync.models import ProductMapping, SyncEventRecord, SyncRunSummary


class _AlreadyExists(Exception):
    pass


class _FakeSnapshot:
    def __init__(self, data: dict[str, Any] | None) -> None:
        self._data = data
        self.exists = data is not None

    def to_dict(self) -> dict[str, Any]:
        assert self._data is not None
        return dict(self._data)


class _FakeDocRef:
    def __init__(self, bucket: dict[str, dict[str, Any]], doc_id: str) -> None:
        self._bucket = bucket
        self._doc_id = doc_id

    def get(self) -> _FakeSnapshot:
        return _FakeSnapshot(self._bucket.get(self._doc_id))

    def set(self, data: dict[str, Any]) -> None:
        self._bucket[self._doc_id] = dict(data)

    def create(self, data: dict[str, Any]) -> None:
        if self._doc_id in self._bucket:
            raise _AlreadyExists(f"Document {self._doc_id} already exists")
        self._bucket[self._doc_id] = dict(data)


class _FakeQuery:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def limit(self, n: int) -> _FakeQuery:
        return _FakeQuery(self._rows[:n])

    def stream(self) -> list[_FakeSnapshot]:
        return [_FakeSnapshot(r) for r in self._rows]


class _FakeCollection:
    def __init__(self, bucket: dict[str, dict[str, Any]]) -> None:
        self._bucket = bucket

    def document(self, doc_id: str) -> _FakeDocRef:
        return _FakeDocRef(self._bucket, doc_id)

    def where(self, field: str, op: str, value: Any) -> _FakeQuery:
        assert op == "=="
        matches = [row for row in self._bucket.values() if row.get(field) == value]
        return _FakeQuery(matches)

    def stream(self) -> list[_FakeSnapshot]:
        return [_FakeSnapshot(row) for row in self._bucket.values()]


class _FakeFirestoreClient:
    def __init__(self) -> None:
        self._collections: dict[str, dict[str, dict[str, Any]]] = {}

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self._collections.setdefault(name, {}))


def test_firestore_state_store_mappings_events_runs_and_categories() -> None:
    store = FirestoreStateStore(client=_FakeFirestoreClient())

    now = datetime(2026, 12, 12, 18, 0, 0, tzinfo=UTC)
    mapping = ProductMapping(
        sku="SKU/SPECIAL-01",
        woo_product_id=101,
        woo_variation_id=202,
        ebay_item_id="EB-99",
        ebay_sku="SKU/SPECIAL-01",
        last_synced_qty=10,
        last_woo_qty=10,
        last_ebay_qty=10,
        last_synced_at=now,
        last_pushed_to_woo_at=now,
    )
    store.upsert_mapping(mapping)

    assert store.count_mappings() == 1
    by_sku = store.get_mapping_by_sku("SKU/SPECIAL-01")
    assert by_sku is not None and by_sku.woo_variation_id == 202
    by_ebay = store.get_mapping_by_ebay_item("EB-99", "SKU/SPECIAL-01")
    assert by_ebay is not None and by_ebay.sku == "SKU/SPECIAL-01"
    by_woo = store.get_mapping_by_woo_id(101, 202)
    assert by_woo is not None and by_woo.ebay_item_id == "EB-99"

    # Idempotent event insertion
    ev = SyncEventRecord(
        idempotency_key="woo:order:44:deduct",
        source="woo_webhook",
        event_type="woo_order_deduct",
        sku="SKU/SPECIAL-01",
        delta=-2,
    )
    assert store.has_event("woo:order:44:deduct") is False
    assert store.record_event(ev) is True
    assert store.has_event("woo:order:44:deduct") is True
    assert store.record_event(ev) is False
    assert len(store.list_recent_events(limit=5)) == 1

    # Sync runs
    summary = SyncRunSummary(
        run_id="run-free-1",
        mode="full",
        dry_run=True,
        started_at=now,
        status="completed",
    )
    store.save_sync_run(summary)
    latest = store.get_latest_sync_run()
    assert latest is not None and latest["run_id"] == "run-free-1"

    # Category cache
    assert store.get_cached_category_id("Dog Toys") is None
    store.set_cached_category_id("Dog Toys", 88)
    assert store.get_cached_category_id("  dog toys ") == 88
