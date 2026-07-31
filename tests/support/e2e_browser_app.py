from __future__ import annotations

import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from oracle.api.app import create_app
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, StorageSettings, ToolSettings, load_settings
from oracle.core.hashing import sha256_json
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.repositories import ForecastRunRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.source_cache import SourceCache

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_TEMPORARY_DIRECTORY = TemporaryDirectory(prefix="oracle-e2e-")
_STATE_ROOT = Path(_TEMPORARY_DIRECTORY.name)
_RUN_ID = "run-e2e-seeded"
_MARKET_TICKER = "KXHERMETIC-26DEC31-T1"

os.environ.pop("GOOGLE_CLOUD_PROJECT", None)
os.environ.pop("ORACLE_E2E_FIRECRAWL_API_KEY", None)
os.environ.pop("ORACLE_E2E_VERTEX_PROJECT", None)

_base_settings = load_settings(_REPOSITORY_ROOT / "config" / "default.toml")
_settings = _base_settings.model_copy(
    update={
        "database": DatabaseSettings(
            url=f"sqlite+pysqlite:///{_STATE_ROOT / 'oracle.sqlite3'}"
        ),
        "storage": StorageSettings(blob_dir=_STATE_ROOT / "blobs"),
        "tools": ToolSettings(
            registry_path=_REPOSITORY_ROOT / "config" / "tools.toml",
            cache_dir=_STATE_ROOT / "tool-cache",
            bootstrap_enabled=False,
            live_api_enabled=False,
            live_web_enabled=False,
        ),
        "llm": _base_settings.llm.model_copy(
            update={
                "vertex_project": None,
                "vertex_project_env": "ORACLE_E2E_VERTEX_PROJECT",
            }
        ),
        "forecasting": _base_settings.forecasting.model_copy(
            update={
                "agent_registry_path": _REPOSITORY_ROOT / "config" / "agents.toml"
            }
        ),
    }
)

_engine = create_db_engine(_settings.database.url)
create_schema(_engine)
_session_factory = create_session_factory(_engine)


async def _seed_run() -> None:
    blob_store = BlobStore(_settings.storage.blob_dir)
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=_MARKET_TICKER,
                title="Will the hermetic forecast resolve yes?",
                rules_primary="Resolves Yes only if the local fixture condition is met.",
                settlement_sources=("Hermetic fixture",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.41,
                    yes_ask=0.45,
                    no_bid=0.55,
                    no_ask=0.59,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store),
        ),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run(_MARKET_TICKER)
    with session_scope(_session_factory) as session:
        ForecastRunRepository(session, blob_store).save_result(
            run_id=_RUN_ID,
            config_hash=sha256_json({"fixture": "e2e"}),
            result=result,
        )


asyncio.run(_seed_run())

_manager = ForecastOperationManager(
    settings=_settings,
    session_factory=_session_factory,
)

app = create_app(
    _session_factory,
    settings=_settings,
    security=BrowserSecurity(csrf_token="e2e-csrf-token"),
    operation_manager=_manager,
    frontend_dir=_REPOSITORY_ROOT / "web" / "dist",
)
