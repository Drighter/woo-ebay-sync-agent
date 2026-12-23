"""Size-aware fuzzy duplicate guard preventing duplicate WooCommerce drafts from unlinked eBay listings."""

from __future__ import annotations

import re
from dataclasses import dataclass
from difflib import SequenceMatcher

from woo_ebay_sync.models import EbayListing, ProductKind, WooProduct

GENERIC_PET_WORDS = frozenset(
    {
        "dog",
        "dogs",
        "puppy",
        "cat",
        "cats",
        "pet",
        "pets",
        "treat",
        "treats",
        "chew",
        "chews",
        "natural",
        "naturals",
        "usa",
        "made",
        "fresh",
        "for",
        "and",
        "the",
        "with",
        "bulk",
        "pack",
        "count",
        "ct",
        "pcs",
        "piece",
        "pieces",
        "oz",
        "lb",
        "lbs",
        "pound",
        "pounds",
        "size",
        "dental",
        "healthy",
        "premium",
        "genuine",
        "free",
        "shipping",
        "new",
        "lot",
        "all",
    }
)

# Size patterns ordered longest-first so "extra large" matches before "large"
_SIZE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("extra_small", re.compile(r"\b(?:extra\s*small|x-?small|xs)\b", re.IGNORECASE)),
    ("extra_large", re.compile(r"\b(?:extra\s*large|x-?large|xl|xxl|jumbo)\b", re.IGNORECASE)),
    ("small", re.compile(r"\b(?:small|sm)\b", re.IGNORECASE)),
    ("medium", re.compile(r"\b(?:medium|med)\b", re.IGNORECASE)),
    ("large", re.compile(r"\b(?:large|lg)\b", re.IGNORECASE)),
)


@dataclass(frozen=True)
class DuplicateCandidate:
    """Best existing WooCommerce product match that looks like a potential duplicate."""

    woo_product_id: int
    woo_name: str
    woo_sku: str
    score: float
    reason: str


def normalize_title(text: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).strip()
    return re.sub(r"\s+", " ", cleaned)


def extract_size_tags(text: str) -> set[str]:
    """Extract canonical size buckets (e.g., small, medium, large, extra_large) from a title."""
    remaining = text or ""
    found: set[str] = set()
    for label, pattern in _SIZE_PATTERNS:
        if pattern.search(remaining):
            found.add(label)
            # Remove matched span so "extra large" does not also trigger "large"
            remaining = pattern.sub(" ", remaining)
    return found


def distinctive_tokens(text: str) -> set[str]:
    toks = set(normalize_title(text).split())
    # Drop generic store words, pure numbers, and single characters
    return {
        t
        for t in toks
        if t not in GENERIC_PET_WORDS and not t.isdigit() and len(t) > 1
    }


def score_duplicate_similarity(ebay_title: str, woo_name: str) -> tuple[float, str]:
    """Compute a size-aware duplicate similarity score in [0.0, 1.0].

    If both titles carry explicit *different* size qualifiers (e.g., Yak Chews SMALL vs
    Yak Chews LARGE), returns 0.0 so separate size listings are never treated as duplicates.
    """
    ebay_sizes = extract_size_tags(ebay_title)
    woo_sizes = extract_size_tags(woo_name)
    if ebay_sizes and woo_sizes and ebay_sizes.isdisjoint(woo_sizes):
        return 0.0, f"size_mismatch:{sorted(ebay_sizes)}!={sorted(woo_sizes)}"

    e_dist = distinctive_tokens(ebay_title)
    w_dist = distinctive_tokens(woo_name)
    if not e_dist or not w_dist:
        return 0.0, "no_distinctive_tokens"

    inter = e_dist & w_dist
    if not inter:
        return 0.0, "no_token_overlap"

    # Require at least 2 shared distinctive tokens unless the Woo title itself has only 1–2 words
    if len(inter) == 1 and len(w_dist) >= 3:
        return 0.0, "single_token_overlap_only"

    contain_woo = len(inter) / len(w_dist)
    contain_ebay = len(inter) / len(e_dist)
    jaccard = len(inter) / len(e_dist | w_dist)
    seq_ratio = SequenceMatcher(None, normalize_title(woo_name), normalize_title(ebay_title)).ratio()

    # WooCommerce titles are concise while eBay titles are keyword-stuffed, so Woo containment
    # carries the highest weight.
    score = 0.50 * contain_woo + 0.25 * jaccard + 0.15 * seq_ratio + 0.10 * contain_ebay
    score = round(min(1.0, score), 3)
    reason = (
        f"overlap={len(inter)}/{len(w_dist)} "
        f"contain_woo={contain_woo:.2f} jaccard={jaccard:.2f} seq={seq_ratio:.2f}"
    )
    return score, reason


def find_potential_duplicate(
    listing: EbayListing,
    woo_items: list[WooProduct],
    *,
    threshold: float = 0.58,
) -> DuplicateCandidate | None:
    """Return the highest-scoring existing WooCommerce product matching `listing`, if >= threshold."""
    best: DuplicateCandidate | None = None
    for item in woo_items:
        if item.product_type not in (ProductKind.SIMPLE, ProductKind.VARIABLE):
            continue
        score, reason = score_duplicate_similarity(listing.title, item.name)
        if score >= threshold and (best is None or score > best.score):
            best = DuplicateCandidate(
                woo_product_id=item.woo_product_id,
                woo_name=item.name,
                woo_sku=item.sku,
                score=score,
                reason=reason,
            )
    return best
