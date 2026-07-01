from __future__ import annotations

from pathlib import Path

from oracle.cli.main import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    _build_forecasting_engine,
    _build_research_engine,
)
from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
)
from oracle.evidence.schemas import EvidenceGraph
from oracle.market.schemas import ForecastQuestion
from oracle.persistence.blob_store import BlobStore
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority


async def test_build_research_engine_uses_configured_tool_cache(tmp_path: Path) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text(
        """
[[tools]]
id = "web_search"
domain = "general"
aliases = ["web"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    engine = _build_research_engine(
        ResearchEngineChoice.DETERMINISTIC,
        settings,
        BlobStore(settings.storage.blob_dir),
    )
    plan = ResearchPlan(
        market_ticker="KXABC-26DEC31-T1",
        tasks=(
            ResearchTask(
                task_id="task_1",
                question="Find current evidence.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("web",),
                dedup_key="KXABC-26DEC31-T1:current",
            ),
        ),
    )

    first = await engine.gather(plan)
    second = await engine.gather(plan)

    assert first.fetches[0].metadata["tool_cache_hit"] is False
    assert second.fetches[0].metadata["tool_cache_hit"] is True
    assert any(settings.tools.cache_dir.iterdir())


async def test_build_forecasting_engine_uses_configured_agent_roster(tmp_path: Path) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    agents_path = tmp_path / "agents.toml"
    agents_path.write_text(
        """
[[agents]]
id = "custom_skeptic"
name = "Custom skeptic"
role = "skeptic"
weight = 0.7
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        agent_registry_path=agents_path,
    )
    engine = _build_forecasting_engine(ForecastEngineChoice.DETERMINISTIC, settings)

    forecasts = await engine.blind_forecasts(
        ForecastQuestion(
            market_ticker="KXABC-26DEC31-T1",
            title="Will the event happen?",
            proposition="Will the event happen?",
            resolution_criteria="Resolves Yes if the event happens.",
            settlement_sources=("Official source",),
        ),
        EvidenceGraph(),
    )

    assert [forecast.agent_id for forecast in forecasts] == ["custom_skeptic"]
    assert forecasts[0].agent_weight == 0.7


def _settings(
    *,
    tmp_path: Path,
    registry_path: Path,
    agent_registry_path: Path | None = None,
) -> Settings:
    return Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            registry_path=registry_path,
            cache_dir=tmp_path / "tool-cache",
            bootstrap_enabled=True,
        ),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://kalshi-demo.test/trade-api/v2",
        ),
        llm=LLMSettings(),
        forecasting=ForecastingSettings(
            agent_registry_path=agent_registry_path or Path("config/agents.toml")
        ),
    )
