from __future__ import annotations

import pytest

# Provider credentials from the developer's shell once made 13 tests pass on a laptop
# and fail on a clean server. Tests that need them set fakes explicitly.
_HOST_PROVIDER_ENV = (
    "FIRECRAWL_API_KEY",
    "GOOGLE_VERTEX_PROJECT",
    "GOOGLE_VERTEX_LOCATION",
    "GOOGLE_VERTEX_QUOTA_PROJECT",
    "GOOGLE_CLOUD_PROJECT",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "ORACLE_KALSHI_DEMO_API_KEY_ID",
    "ORACLE_KALSHI_PRODUCTION_API_KEY_ID",
)


@pytest.fixture(autouse=True)
def _isolate_host_provider_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _HOST_PROVIDER_ENV:
        monkeypatch.delenv(name, raising=False)
