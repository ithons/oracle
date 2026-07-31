from __future__ import annotations

from pathlib import Path

from oracle.config import Settings, build_settings_snapshot
from oracle.core.hashing import sha256_bytes
from oracle.core.types import JsonValue
from oracle.forecasting.roster import load_agent_roster
from oracle.llm.prompts import parse_prompt_file
from oracle.orchestration.workflow import RunExecutionMode
from oracle.recommendation.fees import CURRENT_KALSHI_FEE_SCHEDULE

RUN_MANIFEST_VERSION = 1


def build_run_config_snapshot(
    settings: Settings,
    *,
    execution_mode: RunExecutionMode,
    prompt_dir: Path = Path("prompts"),
) -> dict[str, JsonValue]:
    snapshot = build_settings_snapshot(settings)
    snapshot["run_manifest"] = {
        "version": RUN_MANIFEST_VERSION,
        "execution_mode": execution_mode.value,
        "prompts": [
            _prompt_manifest(path) for path in sorted(prompt_dir.glob("*.md"))
        ],
        "agent_roster": _agent_roster_manifest(settings.forecasting.agent_registry_path),
        "tool_registry": _file_manifest(settings.tools.registry_path),
        "recommendation_policy": _recommendation_policy_manifest(settings),
    }
    return snapshot


def _prompt_manifest(path: Path) -> dict[str, JsonValue]:
    prompt = parse_prompt_file(path)
    return {
        "path": str(path),
        "name": prompt.name,
        "version": prompt.version,
        "content_hash": _content_hash(path),
    }


def _agent_roster_manifest(path: Path) -> dict[str, JsonValue]:
    agents = load_agent_roster(path)
    return {
        **_file_manifest(path),
        "agents": [
            {
                "agent_id": agent.agent_id,
                "content_hash": agent.content_hash,
            }
            for agent in agents
        ],
    }


def _file_manifest(path: Path) -> dict[str, JsonValue]:
    return {
        "path": str(path),
        "content_hash": _content_hash(path),
    }


def _content_hash(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def _recommendation_policy_manifest(settings: Settings) -> dict[str, JsonValue]:
    forecasting = settings.forecasting
    schedule = CURRENT_KALSHI_FEE_SCHEDULE
    return {
        "min_recommendation_edge": forecasting.min_recommendation_edge,
        "uncertainty_buffer": forecasting.uncertainty_buffer,
        "order_quantity": forecasting.order_quantity,
        "max_quote_age_seconds": forecasting.max_quote_age_seconds,
        "kalshi_member_type": forecasting.kalshi_member_type.value,
        "fee_schedule": {
            "schedule_id": schedule.schedule_id,
            "effective_date": schedule.effective_date.isoformat(),
            "taker_coefficient": str(schedule.taker_coefficient),
            "maker_coefficient": str(schedule.maker_coefficient),
            "trade_fee_quantum": str(schedule.trade_fee_quantum),
            "direct_balance_quantum": str(schedule.direct_balance_quantum),
            "non_direct_balance_quantum": str(schedule.non_direct_balance_quantum),
        },
    }
