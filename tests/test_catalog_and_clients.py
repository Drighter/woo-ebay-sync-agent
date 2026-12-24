"""Tests for catalog payload builders, webhook crypto helpers, and eBay/Woo clients."""

from __future__ import annotations

import base64
import hashlib
import hmac
from decimal import Decimal

import httpx
import pytest
import respx

from woo_ebay_sync.clients.ebay import (
    EbayAuthError,
    EbayClient,
    EbayOutOfStockControlError,
    build_ebay_oauth_authorize_url,
    compute_ebay_challenge_response,
    exchange_authorization_code,
    extract_oauth_code,
    generate_fallback_sku,
)
from woo_ebay_sync.clients.woocommerce import (
    WooAuthOrWafError,
    WooCommerceClient,
    verify_woocommerce_webhook_signature,
)
from woo_ebay_sync.config import Settings
from woo_ebay_sync.engine.catalog import (
    build_simple_product_payload,
    build_variable_product_payload,
)
from woo_ebay_sync.models import EbayApiSource, EbayListing, EbayVariation


def test_woocommerce_hmac_signature_verification() -> None:
    secret = "super-secret-woo"
    body = b'{"id": 101, "status": "processing"}'
    sig = base64.b64encode(hmac.new(secret.encode(), body, hashlib.sha256).digest()).decode()
    assert verify_woocommerce_webhook_signature(body, sig, secret) is True
    assert verify_woocommerce_webhook_signature(body, "bad-sig", secret) is False
    assert verify_woocommerce_webhook_signature(body, None, secret) is False


def test_ebay_challenge_hash_matches_spec() -> None:
    challenge = "abc123"
    token = "my_verification_token_32_characters_long"
    endpoint = "https://sync.example.com/webhooks/ebay/notifications"
    expected = hashlib.sha256((challenge + token + endpoint).encode("utf-8")).hexdigest()
    assert compute_ebay_challenge_response(challenge, token, endpoint) == expected


def test_build_simple_and_variable_payloads() -> None:
    simple = EbayListing(
        ebay_item_id="111222333",
        sku="ITEM-BED-M",
        title="Orthopedic Dog Bed",
        description="<p>Cozy pet bed</p>",
        price=Decimal("49.99"),
        quantity=8,
        image_urls=["https://img.example/1.jpg", "https://img.example/1.jpg"],
        categories=["Dog Beds"],
        listing_url="https://www.ebay.com/itm/111222333",
    )
    payload = build_simple_product_payload(simple, category_ids=[42], status="draft")
    assert payload["type"] == "simple"
    assert payload["status"] == "draft"
    assert payload["sku"] == "ITEM-BED-M"
    assert payload["regular_price"] == "49.99"
    assert payload["stock_quantity"] == 8
    assert payload["categories"] == [{"id": 42}]
    assert len(payload["images"]) == 1
    meta = {m["key"]: m["value"] for m in payload["meta_data"]}
    assert meta["_ebay_item_id"] == "111222333"

    variable = EbayListing(
        ebay_item_id="999888777",
        sku="ITEM-HARNESS",
        title="No-Pull Dog Harness",
        description="<p>Reflective harness</p>",
        price=Decimal("24.99"),
        quantity=12,
        image_urls=["https://img.example/parent.jpg"],
        variations=[
            EbayVariation(
                sku="ITEM-HARNESS-RED-S",
                ebay_item_id="999888777",
                price=Decimal("24.99"),
                quantity=5,
                attributes={"Color": "Red", "Size": "S"},
                image_urls=["https://img.example/red.jpg"],
            ),
            EbayVariation(
                sku="ITEM-HARNESS-BLUE-L",
                ebay_item_id="999888777",
                price=Decimal("27.99"),
                quantity=7,
                attributes={"Color": "Blue", "Size": "L"},
                image_urls=["https://img.example/blue.jpg"],
            ),
        ],
    )
    parent, children = build_variable_product_payload(variable, category_ids=[7], status="draft")
    assert parent["type"] == "variable"
    assert parent["status"] == "draft"
    assert len(parent["attributes"]) == 2
    assert parent["attributes"][0]["options"] == ["Red", "Blue"]
    assert len(children) == 2
    assert children[0]["sku"] == "ITEM-HARNESS-RED-S"
    assert children[0]["image"] == {"src": "https://img.example/red.jpg"}
    assert children[1]["regular_price"] == "27.99"


@pytest.mark.asyncio
async def test_ebay_trading_api_fetches_variable_and_simple_listings() -> None:
    settings = Settings(
        ebay_environment="sandbox",
        ebay_api_mode="trading",
        ebay_access_token="test-token",
    )

    selling_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <GetMyeBaySellingResponse xmlns="urn:ebay:apis:eBLBaseComponents">
      <Ack>Success</Ack>
      <ActiveList>
        <ItemArray>
          <Item><ItemID>3001</ItemID></Item>
        </ItemArray>
        <PaginationResult><TotalNumberOfPages>1</TotalNumberOfPages></PaginationResult>
      </ActiveList>
    </GetMyeBaySellingResponse>"""

    item_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <GetItemResponse xmlns="urn:ebay:apis:eBLBaseComponents">
      <Ack>Success</Ack>
      <Item>
        <ItemID>3001</ItemID>
        <Title>Woo-eBay Plush Collar</Title>
        <Description>&lt;p&gt;Soft collar&lt;/p&gt;</Description>
        <PrimaryCategory><CategoryName>Pet Supplies:Dog Supplies:Collars</CategoryName></PrimaryCategory>
        <PictureDetails><PictureURL>https://i.ebayimg.com/collar.jpg</PictureURL></PictureDetails>
        <ListingDetails><ViewItemURL>https://www.ebay.com/itm/3001</ViewItemURL></ListingDetails>
        <SellingStatus><CurrentPrice currencyID="USD">18.50</CurrentPrice><QuantitySold>2</QuantitySold></SellingStatus>
        <Quantity>10</Quantity>
        <Variations>
          <Pictures>
            <VariationSpecificName>Color</VariationSpecificName>
            <VariationSpecificPictureSet>
              <VariationSpecificValue>Teal</VariationSpecificValue>
              <PictureURL>https://i.ebayimg.com/teal.jpg</PictureURL>
            </VariationSpecificPictureSet>
          </Pictures>
          <Variation>
            <SKU>ITEM-COL-TEAL-M</SKU>
            <StartPrice currencyID="USD">18.50</StartPrice>
            <Quantity>6</Quantity>
            <SellingStatus><QuantitySold>1</QuantitySold></SellingStatus>
            <VariationSpecifics>
              <NameValueList><Name>Color</Name><Value>Teal</Value></NameValueList>
              <NameValueList><Name>Size</Name><Value>M</Value></NameValueList>
            </VariationSpecifics>
          </Variation>
        </Variations>
      </Item>
    </GetItemResponse>"""

    with respx.mock:
        def _handler(request: httpx.Request) -> httpx.Response:
            call = request.headers.get("X-EBAY-API-CALL-NAME")
            if call == "GetMyeBaySelling":
                return httpx.Response(200, text=selling_xml)
            if call == "GetItem":
                return httpx.Response(200, text=item_xml)
            if call == "ReviseInventoryStatus":
                return httpx.Response(
                    200,
                    text='<ReviseInventoryStatusResponse xmlns="urn:ebay:apis:eBLBaseComponents"><Ack>Success</Ack></ReviseInventoryStatusResponse>',
                )
            return httpx.Response(404)

        respx.post("https://api.sandbox.ebay.com/ws/api.dll").mock(side_effect=_handler)

        async with EbayClient(settings) as client:
            listings = await client.fetch_active_listings()
            assert len(listings) == 1
            listing = listings[0]
            assert listing.ebay_item_id == "3001"
            assert listing.sku == generate_fallback_sku("3001")
            assert listing.sku_was_generated is True
            assert listing.categories == ["Collars"]
            assert len(listing.variations) == 1
            assert listing.variations[0].sku == "ITEM-COL-TEAL-M"
            assert listing.variations[0].quantity == 5  # 6 - 1 sold
            assert listing.variations[0].image_urls == ["https://i.ebayimg.com/teal.jpg"]

            await client.update_inventory(
                ebay_item_id="3001",
                sku="ITEM-COL-TEAL-M",
                quantity=4,
                api_source=EbayApiSource.TRADING,
            )


@pytest.mark.asyncio
async def test_ebay_inventory_api_oauth_and_bulk_update() -> None:
    settings = Settings(
        ebay_environment="sandbox",
        ebay_api_mode="inventory",
        ebay_client_id="cid",
        ebay_client_secret="csec",
        ebay_refresh_token="rtok",
    )

    with respx.mock:
        respx.post("https://api.sandbox.ebay.com/identity/v1/oauth2/token").mock(
            return_value=httpx.Response(200, json={"access_token": "fresh-token", "expires_in": 7200})
        )
        respx.get("https://api.sandbox.ebay.com/sell/inventory/v1/inventory_item").mock(
            return_value=httpx.Response(
                200,
                json={
                    "total": 1,
                    "inventoryItems": [
                        {
                            "sku": "ITEM-TOY-01",
                            "availability": {"shipToLocationAvailability": {"quantity": 9}},
                            "product": {
                                "title": "Squeaky Plush Duck",
                                "description": "Durable toy",
                                "imageUrls": ["https://img.example/duck.jpg"],
                            },
                        }
                    ],
                },
            )
        )
        respx.get("https://api.sandbox.ebay.com/sell/inventory/v1/offer").mock(
            return_value=httpx.Response(
                200,
                json={
                    "offers": [
                        {
                            "offerId": "OFF-123",
                            "status": "PUBLISHED",
                            "listing": {"listingId": "5550001"},
                            "pricingSummary": {"price": {"value": "14.99", "currency": "USD"}},
                            "storeCategoryNames": ["Dog Toys"],
                        }
                    ]
                },
            )
        )
        bulk_route = respx.post(
            "https://api.sandbox.ebay.com/sell/inventory/v1/bulk_update_price_quantity"
        ).mock(return_value=httpx.Response(200, json={"responses": []}))

        async with EbayClient(settings) as client:
            listings = await client.fetch_active_listings()
            assert len(listings) == 1
            assert listings[0].sku == "ITEM-TOY-01"
            assert listings[0].offer_id == "OFF-123"
            assert listings[0].quantity == 9

            await client.update_inventory(
                ebay_item_id="5550001",
                sku="ITEM-TOY-01",
                quantity=7,
                api_source=EbayApiSource.INVENTORY,
                offer_id="OFF-123",
            )
            assert bulk_route.called


@pytest.mark.asyncio
async def test_ebay_oauth_helper_and_placeholder_validation() -> None:
    url = build_ebay_oauth_authorize_url(
        client_id="app-123",
        ru_name="YourApp_RuName",
        environment="production",
    )
    assert url.startswith("https://auth.ebay.com/oauth2/authorize?")
    assert "client_id=app-123" in url
    assert "redirect_uri=YourApp_RuName" in url

    raw_code = extract_oauth_code("https://your-store.example.com/cb?code=v%5E1.1%23abc123&expires_in=299")
    assert raw_code == "v^1.1#abc123"
    assert extract_oauth_code("v%5E1.1%23raw") == "v^1.1#raw"

    settings = Settings(
        woo_consumer_key="ck_xxxxxxxxxxxxxxxxxxxx",
        woo_consumer_secret="cs_xxxxxxxxxxxxxxxxxxxx",
        ebay_environment="sandbox",
        ebay_client_id="cid-live",
        ebay_client_secret="csec-live",
        ebay_refresh_token="your-ebay-oauth-user-refresh-token",
    )
    missing = settings.validate_remote_credentials()
    assert "WOO_CONSUMER_KEY" in missing
    assert "WOO_CONSUMER_SECRET" in missing
    assert "EBAY_REFRESH_TOKEN" in missing

    with respx.mock:
        respx.post("https://api.sandbox.ebay.com/identity/v1/oauth2/token").mock(
            return_value=httpx.Response(
                200,
                json={
                    "access_token": "at-1",
                    "expires_in": 7200,
                    "refresh_token": "rt-18months",
                    "refresh_token_expires_in": 47304000,
                },
            )
        )
        tokens = await exchange_authorization_code(
            settings,
            authorization_code="https://your-store.example.com/cb?code=v%5E1.1%23abc123",
            ru_name="YourApp_RuName",
        )
        assert tokens["refresh_token"] == "rt-18months"


@pytest.mark.asyncio
async def test_ebay_trading_skuless_variation_uses_revise_fixed_price_and_detects_oos_control() -> None:
    settings = Settings(
        ebay_environment="sandbox",
        ebay_api_mode="trading",
        ebay_access_token="test-token",
    )
    revise_fixed_ok = """<?xml version="1.0" encoding="utf-8"?>
<ReviseFixedPriceItemResponse xmlns="urn:ebay:apis:eBLBaseComponents">
  <Ack>Success</Ack>
</ReviseFixedPriceItemResponse>"""
    revise_oos_err = """<?xml version="1.0" encoding="utf-8"?>
<ReviseInventoryStatusResponse xmlns="urn:ebay:apis:eBLBaseComponents">
  <Ack>Failure</Ack>
  <Errors>
    <LongMessage>At least one of the variations associated with this listing must have a quantity greater than 0.</LongMessage>
  </Errors>
</ReviseInventoryStatusResponse>"""

    captured_calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        call_name = request.headers.get("X-EBAY-API-CALL-NAME", "")
        body = request.content.decode("utf-8")
        captured_calls.append((call_name, body))
        if call_name == "ReviseFixedPriceItem":
            return httpx.Response(200, text=revise_fixed_ok)
        if call_name == "ReviseInventoryStatus":
            return httpx.Response(200, text=revise_oos_err)
        return httpx.Response(400)

    with respx.mock:
        respx.post("https://api.sandbox.ebay.com/ws/api.dll").mock(side_effect=handler)
        async with EbayClient(settings) as client:
            # 1. SKU-less multi-variation item routes to ReviseFixedPriceItem with VariationSpecifics
            await client.update_inventory(
                ebay_item_id="200000000099",
                sku="EBAY-200000000099-ABE232C1",
                quantity=10,
                api_source=EbayApiSource.TRADING,
                variation_attributes={"Size": "20 Pounds Large"},
                variation_price=Decimal("81.99"),
                is_variation=True,
            )
            assert captured_calls[0][0] == "ReviseFixedPriceItem"
            assert "<Name>Size</Name><Value>20 Pounds Large</Value>" in captured_calls[0][1]
            assert "<StartPrice>81.99</StartPrice>" in captured_calls[0][1]
            assert "<Quantity>10</Quantity>" in captured_calls[0][1]

            # 2. Out-of-Stock Control rejection raises typed EbayOutOfStockControlError
            with pytest.raises(EbayOutOfStockControlError):
                await client.update_inventory(
                    ebay_item_id="200000000099",
                    sku="SKU-VAR-1",
                    quantity=0,
                    api_source=EbayApiSource.TRADING,
                    is_variation=True,
                )


@pytest.mark.asyncio
async def test_auth_and_waf_circuit_breakers_prevent_repeated_lockout_calls() -> None:
    ebay_settings = Settings(
        ebay_environment="sandbox",
        ebay_client_id="cid-1",
        ebay_client_secret="csec-1",
        ebay_refresh_token="revoked-token",
    )
    woo_settings = Settings(
        woo_store_url="https://your-store.example.com",
        woo_consumer_key="ck_test",
        woo_consumer_secret="cs_test",
    )

    with respx.mock:
        ebay_token_route = respx.post("https://api.sandbox.ebay.com/identity/v1/oauth2/token").mock(
            return_value=httpx.Response(
                400,
                json={"error": "invalid_grant", "error_description": "refresh token invalid"},
            )
        )
        woo_products_route = respx.get("https://your-store.example.com/wp-json/wc/v3/products").mock(
            return_value=httpx.Response(403, text="Attention Required! | Cloudflare")
        )

        # eBay: trips circuit breaker after 1 failed refresh; 2nd call makes ZERO HTTP requests
        async with EbayClient(ebay_settings) as ebay_client:
            with pytest.raises(EbayAuthError):
                await ebay_client.get_access_token()
            with pytest.raises(EbayAuthError):
                await ebay_client.get_access_token()
            assert ebay_token_route.call_count == 1

        # WooCommerce: trips circuit breaker after 1 HTTP 403; 2nd call makes ZERO HTTP requests
        async with WooCommerceClient(woo_settings) as woo_client:
            with pytest.raises(WooAuthOrWafError):
                await woo_client.list_all_products()
            with pytest.raises(WooAuthOrWafError):
                await woo_client.list_all_products()
            assert woo_products_route.call_count == 1
