"""Test configuration isolating unit tests from any developer-local `.env` file."""

from __future__ import annotations

import pytest

from woo_ebay_sync.config import Settings


@pytest.fixture(autouse=True)
def _isolate_settings_from_local_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent local `.env` overrides (e.g. EBAY_READ_ONLY=true) from leaking into unit tests."""
    monkeypatch.setitem(Settings.model_config, "env_file", None)
