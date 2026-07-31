from oracle.core.types import ForecastPhase, VisibilityPhase
from oracle.tools.executor import build_tool_cache_key
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest


def test_tool_cache_key_changes_when_freshness_ttl_is_reduced() -> None:
    original = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=3600,
        version="firecrawl-search-v1",
    )
    stricter = original.model_copy(update={"cache_ttl_seconds": 300})
    request = ToolRequest(
        request_id="ttl-regression",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="current evidence",
    )

    assert build_tool_cache_key(
        original,
        request,
        VisibilityPhase.BLIND,
    ) != build_tool_cache_key(
        stricter,
        request,
        VisibilityPhase.BLIND,
    )
