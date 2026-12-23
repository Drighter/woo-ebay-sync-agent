"""Core synchronization, catalog mapping, deduplication, and inventory reconciliation engine."""

from woo_ebay_sync.engine.catalog import (
    build_simple_product_payload,
    build_variable_product_payload,
    build_variation_payload,
)
from woo_ebay_sync.engine.dedup import (
    DuplicateCandidate,
    find_potential_duplicate,
    score_duplicate_similarity,
)
from woo_ebay_sync.engine.mapping_import import MappingImportResult, import_mappings_from_csv
from woo_ebay_sync.engine.reconciliation import (
    compute_inventory_decision,
    is_within_echo_window,
)
from woo_ebay_sync.engine.sync_service import SyncService

__all__ = [
    "DuplicateCandidate",
    "MappingImportResult",
    "SyncService",
    "build_simple_product_payload",
    "build_variable_product_payload",
    "build_variation_payload",
    "compute_inventory_decision",
    "find_potential_duplicate",
    "import_mappings_from_csv",
    "is_within_echo_window",
    "score_duplicate_similarity",
]
