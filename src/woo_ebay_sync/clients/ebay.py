"""Async eBay client supporting OAuth2, Sell Inventory API, Trading API XML, and notifications."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import time
import xml.etree.ElementTree as ET
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse

import httpx
import structlog
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from woo_ebay_sync.config import Settings
from woo_ebay_sync.models import EbayApiSource, EbayListing, EbayVariation

logger = structlog.get_logger(__name__)

EBAY_XML_NS = "urn:ebay:apis:eBLBaseComponents"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
DEFAULT_TRADING_COMPAT_LEVEL = "1319"

EBAY_DEFAULT_OAUTH_SCOPES = (
    "https://api.ebay.com/oauth/api_scope",
    "https://api.ebay.com/oauth/api_scope/sell.inventory",
    "https://api.ebay.com/oauth/api_scope/sell.inventory.readonly",
    "https://api.ebay.com/oauth/api_scope/sell.fulfillment.readonly",
)


def build_ebay_oauth_authorize_url(
    *,
    client_id: str,
    ru_name: str,
    environment: str = "production",
    scopes: tuple[str, ...] = EBAY_DEFAULT_OAUTH_SCOPES,
) -> str:
    """Build the eBay OAuth 2.0 seller consent URL."""
    base = (
        "https://auth.sandbox.ebay.com/oauth2/authorize"
        if environment == "sandbox"
        else "https://auth.ebay.com/oauth2/authorize"
    )
    query = urlencode(
        {
            "client_id": client_id,
            "response_type": "code",
            "redirect_uri": ru_name,
            "scope": " ".join(scopes),
        }
    )
    return f"{base}?{query}"


def extract_oauth_code(code_or_url: str) -> str:
    """Extract and URL-decode the eBay OAuth `code` from a raw code or full redirect URL."""
    raw = code_or_url.strip()
    if not raw:
        raise ValueError("Authorization code or callback URL cannot be empty")
    if raw.startswith(("http://", "https://")) or "code=" in raw:
        parsed = urlparse(raw if "://" in raw else f"https://placeholder.local/?{raw.lstrip('?')}")
        codes = parse_qs(parsed.query).get("code")
        if not codes or not codes[0].strip():
            raise ValueError("No 'code' query parameter found in callback URL")
        return unquote(codes[0].strip())
    return unquote(raw)


async def exchange_authorization_code(
    settings: Settings,
    *,
    authorization_code: str,
    ru_name: str,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Exchange a one-time eBay OAuth authorization code for a long-lived refresh token."""
    if not settings.ebay_client_id or not settings.ebay_client_secret:
        raise EbayAPIError("EBAY_CLIENT_ID and EBAY_CLIENT_SECRET must be set before exchanging a code")

    code = extract_oauth_code(authorization_code)
    raw_creds = f"{settings.ebay_client_id}:{settings.ebay_client_secret}".encode()
    basic_header = base64.b64encode(raw_creds).decode("ascii")

    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=httpx.Timeout(settings.ebay_timeout_seconds))
    try:
        response = await client.post(
            settings.ebay_oauth_token_url,
            headers={
                "Authorization": f"Basic {basic_header}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": ru_name,
            },
        )
        if response.status_code >= 400:
            raise EbayAPIError(
                f"eBay OAuth code exchange failed ({response.status_code}): {response.text[:400]}"
            )
        return response.json()
    finally:
        if owns_client:
            await client.aclose()


class EbayTransientError(RuntimeError):
    """Raised on retryable eBay HTTP or transport errors."""


class EbayAPIError(RuntimeError):
    """Raised on non-retryable eBay API failures."""


class EbayAuthError(EbayAPIError):
    """Raised on invalid/revoked eBay OAuth credentials; trips circuit breaker to avoid lockouts."""


class EbayOutOfStockControlError(EbayAPIError):
    """Raised when eBay refuses to set a multi-variation listing's last active variation to 0."""


def compute_ebay_challenge_response(
    challenge_code: str,
    verification_token: str,
    endpoint_url: str,
) -> str:
    """Compute SHA-256 challengeResponse required by eBay Notification API."""
    payload = f"{challenge_code}{verification_token}{endpoint_url}".encode()
    return hashlib.sha256(payload).hexdigest()


def _to_decimal(raw: Any) -> Decimal:
    if raw is None or raw == "":
        return Decimal("0.00")
    try:
        return Decimal(str(raw)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        return Decimal("0.00")


def _safe_int(raw: Any) -> int:
    if raw is None or raw == "":
        return 0
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 0


def _xml_text(element: ET.Element | None, path: str, ns: dict[str, str]) -> str:
    if element is None:
        return ""
    found = element.find(path, ns)
    if found is None or found.text is None:
        return ""
    return found.text.strip()


def generate_fallback_sku(ebay_item_id: str, attributes: dict[str, str] | None = None) -> str:
    """Generate a deterministic SKU when an eBay listing lacks a Custom Label SKU."""
    if not attributes:
        return f"EBAY-{ebay_item_id}"
    canonical = "|".join(f"{k.strip().lower()}={v.strip().lower()}" for k, v in sorted(attributes.items()))
    suffix = hashlib.sha1(canonical.encode("utf-8")).hexdigest()[:8].upper()
    return f"EBAY-{ebay_item_id}-{suffix}"


def _xml_escape(value: str) -> str:
    return (
        value.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
    )


class EbayClient:
    """Async eBay client bridging Sell Inventory API and Trading API XML."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(settings.ebay_timeout_seconds),
        )
        self._cached_access_token: str | None = settings.ebay_access_token or None
        self._token_expires_at: float = float("inf") if settings.ebay_access_token else 0.0
        self._auth_blocked_reason: str | None = None

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> EbayClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    # ------------------------------------------------------------------
    # OAuth 2.0 token management
    # ------------------------------------------------------------------
    async def get_access_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid eBay OAuth user access token, refreshing when needed."""
        if self._auth_blocked_reason is not None:
            raise EbayAuthError(
                f"eBay OAuth circuit breaker open (avoiding account lockout): {self._auth_blocked_reason}"
            )

        now = time.monotonic()
        if (
            not force_refresh
            and self._cached_access_token
            and now < (self._token_expires_at - 120)
        ):
            return self._cached_access_token

        if not (
            self.settings.ebay_client_id
            and self.settings.ebay_client_secret
            and self.settings.ebay_refresh_token
        ):
            if self._cached_access_token:
                return self._cached_access_token
            raise EbayAPIError(
                "Missing eBay OAuth credentials (EBAY_CLIENT_ID, EBAY_CLIENT_SECRET, EBAY_REFRESH_TOKEN)"
            )

        raw_creds = f"{self.settings.ebay_client_id}:{self.settings.ebay_client_secret}".encode()
        basic_header = base64.b64encode(raw_creds).decode("ascii")

        response = await self._client.post(
            self.settings.ebay_oauth_token_url,
            headers={
                "Authorization": f"Basic {basic_header}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={
                "grant_type": "refresh_token",
                "refresh_token": self.settings.ebay_refresh_token,
            },
        )
        if response.status_code in (400, 401, 403):
            body_preview = response.text[:400]
            if (
                response.status_code in (401, 403)
                or "invalid_grant" in body_preview.lower()
                or "invalid_client" in body_preview.lower()
            ):
                self._auth_blocked_reason = f"HTTP {response.status_code}: {body_preview}"
                logger.error(
                    "ebay_auth_circuit_breaker_tripped",
                    status_code=response.status_code,
                    detail=body_preview,
                )
                raise EbayAuthError(
                    f"eBay OAuth token refresh failed ({response.status_code}): {body_preview}"
                )
        if response.status_code >= 400:
            raise EbayAPIError(
                f"eBay OAuth token refresh failed ({response.status_code}): {response.text[:400]}"
            )

        payload = response.json()
        self._cached_access_token = payload["access_token"]
        expires_in = int(payload.get("expires_in", 7200))
        self._token_expires_at = now + expires_in
        logger.info("ebay_oauth_token_refreshed", expires_in=expires_in)
        return self._cached_access_token

    # ------------------------------------------------------------------
    # REST helpers (Sell Inventory API)
    # ------------------------------------------------------------------
    @retry(
        retry=retry_if_exception_type((EbayTransientError, httpx.TransportError)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        reraise=True,
    )
    async def _rest_request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        allow_404: bool = False,
    ) -> dict[str, Any] | None:
        token = await self.get_access_token()
        url = f"{self.settings.ebay_api_base_url}{path}"
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Content-Language": "en-US",
        }
        response = await self._client.request(method, url, headers=headers, params=params, json=json_body)
        if response.status_code == 401 and self.settings.ebay_refresh_token:
            token = await self.get_access_token(force_refresh=True)
            headers["Authorization"] = f"Bearer {token}"
            response = await self._client.request(method, url, headers=headers, params=params, json=json_body)

        if allow_404 and response.status_code == 404:
            return None
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise EbayTransientError(f"eBay REST HTTP {response.status_code}: {response.text[:300]}")
        if response.status_code >= 400:
            raise EbayAPIError(f"eBay REST HTTP {response.status_code} on {method} {path}: {response.text[:500]}")
        return response.json() if response.content else {}

    # ------------------------------------------------------------------
    # Trading API XML helper
    # ------------------------------------------------------------------
    @retry(
        retry=retry_if_exception_type((EbayTransientError, httpx.TransportError)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=1, max=16),
        reraise=True,
    )
    async def _trading_request(self, call_name: str, body_xml: str) -> ET.Element:
        token = await self.get_access_token()
        headers = {
            "X-EBAY-API-SITEID": self.settings.ebay_site_id,
            "X-EBAY-API-COMPATIBILITY-LEVEL": DEFAULT_TRADING_COMPAT_LEVEL,
            "X-EBAY-API-CALL-NAME": call_name,
            "X-EBAY-API-IAF-TOKEN": token,
            "Content-Type": "text/xml; charset=utf-8",
        }
        response = await self._client.post(
            self.settings.ebay_trading_url,
            headers=headers,
            content=body_xml.encode("utf-8"),
        )
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise EbayTransientError(f"eBay Trading HTTP {response.status_code}: {response.text[:300]}")
        if response.status_code >= 400:
            raise EbayAPIError(f"eBay Trading HTTP {response.status_code} on {call_name}: {response.text[:400]}")

        root = ET.fromstring(response.text)
        ns = {"e": EBAY_XML_NS}
        ack = _xml_text(root, "e:Ack", ns)
        if ack in ("Failure", "PartialFailure"):
            errors = [
                _xml_text(err, "e:LongMessage", ns) or _xml_text(err, "e:ShortMessage", ns)
                for err in root.findall("e:Errors", ns)
            ]
            if ack == "Failure":
                error_msg = f"eBay Trading {call_name} failed: {'; '.join(errors)}"
                if any(
                    "at least one of the variations associated with this listing must have a quantity greater than 0"
                    in err_text.lower()
                    for err_text in errors
                ):
                    raise EbayOutOfStockControlError(error_msg)
                raise EbayAPIError(error_msg)
            logger.warning("ebay_trading_partial_failure", call=call_name, errors=errors)
        return root

    # ------------------------------------------------------------------
    # Public catalog & inventory operations
    # ------------------------------------------------------------------
    async def fetch_active_listings(self) -> list[EbayListing]:
        """Fetch active eBay listings using configured API mode (inventory, trading, or hybrid)."""
        mode = self.settings.ebay_api_mode
        listings_by_item_id: dict[str, EbayListing] = {}
        seen_skus: set[str] = set()

        if mode in ("inventory", "hybrid"):
            inv_listings = await self._fetch_inventory_api_listings()
            for listing in inv_listings:
                listings_by_item_id[listing.ebay_item_id] = listing
                seen_skus.add(listing.sku)
                for var in listing.variations:
                    seen_skus.add(var.sku)

        if mode in ("trading", "hybrid"):
            trading_listings = await self._fetch_trading_api_listings(
                skip_item_ids=set(listings_by_item_id.keys())
            )
            for listing in trading_listings:
                if listing.ebay_item_id not in listings_by_item_id:
                    listings_by_item_id[listing.ebay_item_id] = listing

        result = list(listings_by_item_id.values())
        logger.info("ebay_active_listings_fetched", mode=mode, count=len(result))
        return result

    async def _fetch_inventory_api_listings(self) -> list[EbayListing]:
        """Fetch listings managed via the modern eBay Sell Inventory API."""
        items_by_sku: dict[str, dict[str, Any]] = {}
        offset = 0
        limit = 100
        while True:
            data = await self._rest_request(
                "GET",
                "/sell/inventory/v1/inventory_item",
                params={"limit": limit, "offset": offset},
            )
            batch = (data or {}).get("inventoryItems") or []
            for item in batch:
                sku = str(item.get("sku") or "").strip()
                if sku:
                    items_by_sku[sku] = item
            total = int((data or {}).get("total", len(items_by_sku)))
            offset += len(batch)
            if not batch or offset >= total:
                break

        if not items_by_sku:
            return []

        grouped_skus: dict[str, list[str]] = {}
        standalone_skus: list[str] = []
        for sku, item in items_by_sku.items():
            group_ids = item.get("groupIds") or []
            if group_ids:
                grouped_skus.setdefault(str(group_ids[0]), []).append(sku)
            else:
                standalone_skus.append(sku)

        listings: list[EbayListing] = []

        # Standalone simple listings
        for sku in standalone_skus:
            item = items_by_sku[sku]
            offer = await self._get_published_offer_for_sku(sku)
            if offer is None:
                continue
            product = item.get("product") or {}
            qty = _safe_int(
                (item.get("availability") or {})
                .get("shipToLocationAvailability", {})
                .get("quantity")
            )
            listing_id = str((offer.get("listing") or {}).get("listingId") or sku)
            price_info = (offer.get("pricingSummary") or {}).get("price") or {}
            listings.append(
                EbayListing(
                    ebay_item_id=listing_id,
                    sku=sku,
                    title=str(product.get("title") or sku),
                    description=str(offer.get("listingDescription") or product.get("description") or ""),
                    price=_to_decimal(price_info.get("value")),
                    currency=str(price_info.get("currency") or "USD"),
                    quantity=qty,
                    image_urls=[str(u) for u in (product.get("imageUrls") or []) if u],
                    categories=[str(c) for c in (offer.get("storeCategoryNames") or []) if c],
                    offer_id=str(offer.get("offerId") or ""),
                    api_source=EbayApiSource.INVENTORY,
                )
            )

        # Multi-variation item groups
        for group_key, skus in grouped_skus.items():
            group_data = await self._rest_request(
                "GET",
                f"/sell/inventory/v1/inventory_item_group/{quote(group_key, safe='')}",
                allow_404=True,
            ) or {}
            variations: list[EbayVariation] = []
            listing_id = group_key
            group_categories: list[str] = []
            for sku in skus:
                item = items_by_sku[sku]
                offer = await self._get_published_offer_for_sku(sku)
                if offer is None:
                    continue
                listing_id = str((offer.get("listing") or {}).get("listingId") or listing_id)
                if not group_categories:
                    group_categories = [str(c) for c in (offer.get("storeCategoryNames") or []) if c]
                product = item.get("product") or {}
                aspects = product.get("aspects") or {}
                attrs = {
                    str(k): str(v[0])
                    for k, v in aspects.items()
                    if isinstance(v, list) and v
                }
                qty = _safe_int(
                    (item.get("availability") or {})
                    .get("shipToLocationAvailability", {})
                    .get("quantity")
                )
                price_info = (offer.get("pricingSummary") or {}).get("price") or {}
                variations.append(
                    EbayVariation(
                        sku=sku,
                        ebay_item_id=listing_id,
                        offer_id=str(offer.get("offerId") or ""),
                        price=_to_decimal(price_info.get("value")),
                        currency=str(price_info.get("currency") or "USD"),
                        quantity=qty,
                        attributes=attrs,
                        image_urls=[str(u) for u in (product.get("imageUrls") or []) if u],
                        api_source=EbayApiSource.INVENTORY,
                    )
                )

            if not variations:
                continue

            listings.append(
                EbayListing(
                    ebay_item_id=listing_id,
                    sku=group_key,
                    title=str(group_data.get("title") or group_key),
                    description=str(group_data.get("description") or ""),
                    price=min(v.price for v in variations),
                    currency=variations[0].currency,
                    quantity=sum(v.quantity for v in variations),
                    image_urls=[str(u) for u in (group_data.get("imageUrls") or []) if u],
                    categories=group_categories,
                    inventory_group_key=group_key,
                    api_source=EbayApiSource.INVENTORY,
                    variations=variations,
                )
            )

        return listings

    async def _get_published_offer_for_sku(self, sku: str) -> dict[str, Any] | None:
        data = await self._rest_request(
            "GET",
            "/sell/inventory/v1/offer",
            params={"sku": sku, "marketplace_id": self.settings.ebay_marketplace_id},
            allow_404=True,
        )
        offers = (data or {}).get("offers") or []
        for offer in offers:
            if str(offer.get("status") or "").upper() == "PUBLISHED":
                return offer
        return offers[0] if offers else None

    async def _fetch_trading_api_listings(
        self,
        *,
        skip_item_ids: set[str] | None = None,
    ) -> list[EbayListing]:
        """Fetch active listings via Trading API (GetMyeBaySelling + GetItem)."""
        skip = skip_item_ids or set()
        active_item_ids: list[str] = []
        page = 1
        ns = {"e": EBAY_XML_NS}

        while True:
            req_xml = f"""<?xml version="1.0" encoding="utf-8"?>
<GetMyeBaySellingRequest xmlns="{EBAY_XML_NS}">
  <ActiveList>
    <Include>true</Include>
    <Pagination>
      <EntriesPerPage>100</EntriesPerPage>
      <PageNumber>{page}</PageNumber>
    </Pagination>
  </ActiveList>
</GetMyeBaySellingRequest>"""
            root = await self._trading_request("GetMyeBaySelling", req_xml)
            items = root.findall("e:ActiveList/e:ItemArray/e:Item", ns)
            for item_el in items:
                item_id = _xml_text(item_el, "e:ItemID", ns)
                if item_id and item_id not in skip:
                    active_item_ids.append(item_id)

            total_pages = _safe_int(
                _xml_text(root, "e:ActiveList/e:PaginationResult/e:TotalNumberOfPages", ns)
            ) or 1
            if page >= total_pages or not items:
                break
            page += 1

        if not active_item_ids:
            return []

        # Ensure OAuth token is warm before dispatching concurrent GetItem requests
        await self.get_access_token()
        sem = asyncio.Semaphore(self.settings.ebay_trading_concurrency)

        async def _fetch_one(item_id: str) -> EbayListing | None:
            async with sem:
                return await self._get_trading_item(item_id)

        fetched = await asyncio.gather(*(_fetch_one(item_id) for item_id in active_item_ids))
        return [listing for listing in fetched if listing is not None]

    async def _get_trading_item(self, item_id: str) -> EbayListing | None:
        ns = {"e": EBAY_XML_NS}
        req_xml = f"""<?xml version="1.0" encoding="utf-8"?>
<GetItemRequest xmlns="{EBAY_XML_NS}">
  <ItemID>{_xml_escape(item_id)}</ItemID>
  <DetailLevel>ReturnAll</DetailLevel>
  <IncludeItemSpecifics>true</IncludeItemSpecifics>
</GetItemRequest>"""
        root = await self._trading_request("GetItem", req_xml)
        item_el = root.find("e:Item", ns)
        if item_el is None:
            return None

        title = _xml_text(item_el, "e:Title", ns) or f"eBay Item {item_id}"
        description = _xml_text(item_el, "e:Description", ns)
        raw_sku = _xml_text(item_el, "e:SKU", ns)
        sku_was_generated = not bool(raw_sku)
        sku = raw_sku or generate_fallback_sku(item_id)

        price_el = item_el.find("e:SellingStatus/e:CurrentPrice", ns)
        if price_el is None:
            price_el = item_el.find("e:StartPrice", ns)
        price = _to_decimal(price_el.text if price_el is not None else "0")
        currency = price_el.attrib.get("currencyID", "USD") if price_el is not None else "USD"

        total_qty = _safe_int(_xml_text(item_el, "e:Quantity", ns))
        sold_qty = _safe_int(_xml_text(item_el, "e:SellingStatus/e:QuantitySold", ns))
        available_qty = max(0, total_qty - sold_qty)

        image_urls = [
            el.text.strip()
            for el in item_el.findall("e:PictureDetails/e:PictureURL", ns)
            if el.text and el.text.strip()
        ]
        categories: list[str] = []
        primary_cat = _xml_text(item_el, "e:PrimaryCategory/e:CategoryName", ns)
        if primary_cat:
            # eBay returns "Pet Supplies:Dog Supplies:Toys" — take leaf category name
            leaf = primary_cat.split(":")[-1].strip()
            if leaf:
                categories.append(leaf)
        listing_url = _xml_text(item_el, "e:ListingDetails/e:ViewItemURL", ns) or None

        # Variant-specific picture map: (spec_name, spec_value) -> [urls]
        var_pic_map: dict[tuple[str, str], list[str]] = {}
        pic_spec_name = _xml_text(
            item_el, "e:Variations/e:Pictures/e:VariationSpecificName", ns
        )
        if pic_spec_name:
            for pic_set in item_el.findall(
                "e:Variations/e:Pictures/e:VariationSpecificPictureSet", ns
            ):
                spec_val = _xml_text(pic_set, "e:VariationSpecificValue", ns)
                urls = [
                    u.text.strip()
                    for u in pic_set.findall("e:PictureURL", ns)
                    if u.text and u.text.strip()
                ]
                if spec_val and urls:
                    var_pic_map[(pic_spec_name, spec_val)] = urls

        variations: list[EbayVariation] = []
        for var_el in item_el.findall("e:Variations/e:Variation", ns):
            attrs: dict[str, str] = {}
            for nvl in var_el.findall("e:VariationSpecifics/e:NameValueList", ns):
                name = _xml_text(nvl, "e:Name", ns)
                val = _xml_text(nvl, "e:Value", ns)
                if name and val:
                    attrs[name] = val

            var_sku = _xml_text(var_el, "e:SKU", ns) or generate_fallback_sku(item_id, attrs)
            v_price_el = var_el.find("e:StartPrice", ns)
            v_price = _to_decimal(v_price_el.text if v_price_el is not None else price)
            v_currency = (
                v_price_el.attrib.get("currencyID", currency)
                if v_price_el is not None
                else currency
            )
            v_qty = _safe_int(_xml_text(var_el, "e:Quantity", ns))
            v_sold = _safe_int(_xml_text(var_el, "e:SellingStatus/e:QuantitySold", ns))
            v_avail = max(0, v_qty - v_sold)

            v_images: list[str] = []
            for k, v in attrs.items():
                if (k, v) in var_pic_map:
                    v_images.extend(var_pic_map[(k, v)])

            variations.append(
                EbayVariation(
                    sku=var_sku,
                    ebay_item_id=item_id,
                    price=v_price,
                    currency=v_currency,
                    quantity=v_avail,
                    attributes=attrs,
                    image_urls=v_images,
                    api_source=EbayApiSource.TRADING,
                )
            )

        if variations:
            available_qty = sum(v.quantity for v in variations)

        return EbayListing(
            ebay_item_id=item_id,
            sku=sku,
            title=title,
            description=description,
            price=price,
            currency=currency,
            quantity=available_qty,
            image_urls=image_urls,
            categories=categories,
            listing_url=listing_url,
            api_source=EbayApiSource.TRADING,
            variations=variations,
            sku_was_generated=sku_was_generated,
        )

    async def fetch_single_sku_quantity(
        self,
        *,
        sku: str,
        ebay_item_id: str | None = None,
        api_source: EbayApiSource | None = None,
    ) -> tuple[int, str, str | None, EbayApiSource] | None:
        """Targeted single-SKU lookup on eBay without scanning the entire store.

        Returns `(available_qty, ebay_item_id, offer_id, api_source)` or `None` if not found.
        """
        mode = self.settings.ebay_api_mode

        # 1. Try Sell Inventory API by exact SKU when allowed
        if api_source == EbayApiSource.INVENTORY or (
            api_source is None and mode in ("inventory", "hybrid")
        ):
            item = await self._rest_request(
                "GET",
                f"/sell/inventory/v1/inventory_item/{quote(sku, safe='')}",
                allow_404=True,
            )
            if item is not None:
                qty = _safe_int(
                    (item.get("availability") or {})
                    .get("shipToLocationAvailability", {})
                    .get("quantity")
                )
                offer = await self._get_published_offer_for_sku(sku)
                resolved_item_id = (
                    str((offer.get("listing") or {}).get("listingId"))
                    if offer and (offer.get("listing") or {}).get("listingId")
                    else (ebay_item_id or sku)
                )
                offer_id = str(offer.get("offerId")) if offer and offer.get("offerId") else None
                return qty, resolved_item_id, offer_id, EbayApiSource.INVENTORY

        # 2. Try Trading API GetItem when we have an ebay_item_id
        if ebay_item_id and (
            api_source == EbayApiSource.TRADING or (api_source is None and mode in ("trading", "hybrid"))
        ):
            listing = await self._get_trading_item(ebay_item_id)
            if listing is None:
                return None
            if listing.is_variable:
                for var in listing.variations:
                    if var.sku.lower() == sku.lower():
                        return var.quantity, listing.ebay_item_id, var.offer_id, EbayApiSource.TRADING
                return None
            return listing.quantity, listing.ebay_item_id, listing.offer_id, EbayApiSource.TRADING

        return None

    async def update_inventory(
        self,
        *,
        ebay_item_id: str,
        sku: str,
        quantity: int,
        api_source: EbayApiSource,
        offer_id: str | None = None,
        variation_attributes: dict[str, str] | None = None,
        variation_price: Decimal | None = None,
        is_variation: bool = False,
    ) -> None:
        """Update available stock quantity on eBay using the listing's owning API."""
        if self.settings.ebay_read_only:
            logger.warning(
                "ebay_write_blocked_read_only",
                ebay_item_id=ebay_item_id,
                sku=sku,
                quantity=quantity,
            )
            return

        safe_qty = max(0, int(quantity))

        if api_source == EbayApiSource.INVENTORY:
            if offer_id:
                await self._rest_request(
                    "POST",
                    "/sell/inventory/v1/bulk_update_price_quantity",
                    json_body={
                        "requests": [
                            {
                                "sku": sku,
                                "shipToLocationAvailability": {"quantity": safe_qty},
                                "offers": [
                                    {
                                        "offerId": offer_id,
                                        "availableQuantity": safe_qty,
                                    }
                                ],
                            }
                        ]
                    },
                )
            else:
                existing = await self._rest_request(
                    "GET",
                    f"/sell/inventory/v1/inventory_item/{quote(sku, safe='')}",
                ) or {}
                availability = existing.setdefault("availability", {})
                ship_avail = availability.setdefault("shipToLocationAvailability", {})
                ship_avail["quantity"] = safe_qty
                await self._rest_request(
                    "PUT",
                    f"/sell/inventory/v1/inventory_item/{quote(sku, safe='')}",
                    json_body=existing,
                )
            logger.info("ebay_inventory_api_stock_updated", sku=sku, quantity=safe_qty)
            return

        # Multi-SKU Trading API variations without a real eBay Custom Label SKU cannot use
        # ReviseInventoryStatus; fall back to ReviseFixedPriceItem keyed by VariationSpecifics.
        has_synthetic_sku = not sku or sku.startswith("EBAY-")
        if (is_variation or variation_attributes) and has_synthetic_sku:
            attrs = dict(variation_attributes) if variation_attributes else None
            price = variation_price
            if not attrs:
                listing = await self._get_trading_item(ebay_item_id)
                if listing is not None:
                    for var in listing.variations:
                        if var.sku.lower() == sku.lower():
                            attrs = dict(var.attributes)
                            if price is None:
                                price = var.price
                            break
            if attrs:
                nvl_xml = "\n".join(
                    f"          <NameValueList>"
                    f"<Name>{_xml_escape(k)}</Name>"
                    f"<Value>{_xml_escape(v)}</Value>"
                    f"</NameValueList>"
                    for k, v in attrs.items()
                )
                price_xml = (
                    f"        <StartPrice>{price:.2f}</StartPrice>\n"
                    if price is not None and price > 0
                    else ""
                )
                revise_xml = f"""<?xml version="1.0" encoding="utf-8"?>
<ReviseFixedPriceItemRequest xmlns="{EBAY_XML_NS}">
  <Item>
    <ItemID>{_xml_escape(ebay_item_id)}</ItemID>
    <Variations>
      <Variation>
{price_xml}        <Quantity>{safe_qty}</Quantity>
        <VariationSpecifics>
{nvl_xml}
        </VariationSpecifics>
      </Variation>
    </Variations>
  </Item>
</ReviseFixedPriceItemRequest>"""
                await self._trading_request("ReviseFixedPriceItem", revise_xml)
                logger.info(
                    "ebay_trading_api_variation_stock_updated",
                    ebay_item_id=ebay_item_id,
                    sku=sku,
                    attributes=attrs,
                    quantity=safe_qty,
                )
                return

        # Trading API ReviseInventoryStatus
        sku_xml = f"<SKU>{_xml_escape(sku)}</SKU>" if not has_synthetic_sku else ""
        req_xml = f"""<?xml version="1.0" encoding="utf-8"?>
<ReviseInventoryStatusRequest xmlns="{EBAY_XML_NS}">
  <InventoryStatus>
    <ItemID>{_xml_escape(ebay_item_id)}</ItemID>
    {sku_xml}
    <Quantity>{safe_qty}</Quantity>
  </InventoryStatus>
</ReviseInventoryStatusRequest>"""
        await self._trading_request("ReviseInventoryStatus", req_xml)
        logger.info(
            "ebay_trading_api_stock_updated",
            ebay_item_id=ebay_item_id,
            sku=sku,
            quantity=safe_qty,
        )
