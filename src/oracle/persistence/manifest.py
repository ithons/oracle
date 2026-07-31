from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from oracle import __version__
from oracle.config import Settings, build_settings_snapshot
from oracle.core.hashing import sha256_bytes, sha256_json, sha256_text
from oracle.core.types import JsonValue
from oracle.orchestration.workflow import RunExecutionMode
from oracle.recommendation.fees import CURRENT_KALSHI_FEE_SCHEDULE
from oracle.runtime_inputs import (
    RuntimeInputs,
    RuntimePromptSource,
    RuntimeSource,
    capture_runtime_inputs,
)

RUN_MANIFEST_VERSION = 2
_DEFAULT_IMPLEMENTATION_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True, slots=True)
class ImplementationIdentityCheck:
    matches_frozen_snapshot: bool
    frozen_source_hash: str
    current_source_hash: str | None
    frozen_python_file_count: int
    current_python_file_count: int | None


@dataclass(frozen=True, slots=True)
class _ImplementationIdentity:
    oracle_version: str
    python_file_count: int
    source_hash: str

    def manifest(self) -> dict[str, JsonValue]:
        return {
            "oracle_version": self.oracle_version,
            "python_file_count": self.python_file_count,
            "source_hash": self.source_hash,
        }


def build_run_config_snapshot(
    settings: Settings,
    *,
    execution_mode: RunExecutionMode,
    prompt_dir: Path = Path("prompts"),
    implementation_root: Path | None = None,
    runtime_inputs: RuntimeInputs | None = None,
) -> dict[str, JsonValue]:
    inputs = runtime_inputs or capture_runtime_inputs(settings, prompt_dir=prompt_dir)
    snapshot = build_settings_snapshot(settings)
    snapshot["run_manifest"] = {
        "version": RUN_MANIFEST_VERSION,
        "execution_mode": execution_mode.value,
        "prompts": [_prompt_manifest(prompt) for prompt in inputs.prompt_sources],
        "agent_roster": _agent_roster_manifest(inputs),
        "tool_registry": _file_manifest(inputs.tool_registry_source),
        "recommendation_policy": _recommendation_policy_manifest(settings),
        "implementation": _implementation_manifest(implementation_root),
        "provider_routing": _provider_routing_manifest(inputs),
    }
    return snapshot


def _prompt_manifest(prompt_source: RuntimePromptSource) -> dict[str, JsonValue]:
    prompt = prompt_source.template
    return {
        "path": str(prompt_source.source.path),
        "name": prompt.name,
        "version": prompt.version,
        "content_hash": prompt_source.source.content_hash,
    }


def _agent_roster_manifest(inputs: RuntimeInputs) -> dict[str, JsonValue]:
    return {
        **_file_manifest(inputs.agent_roster_source),
        "agents": [
            {
                "agent_id": agent.agent_id,
                "content_hash": agent.content_hash,
            }
            for agent in inputs.agents
        ],
    }


def _file_manifest(source: RuntimeSource) -> dict[str, JsonValue]:
    return {
        "path": str(source.path),
        "content_hash": source.content_hash,
    }


def _content_hash(path: Path) -> str:
    return sha256_bytes(path.read_bytes())


def _capture_implementation_identity(root: Path) -> _ImplementationIdentity:
    package_root = root.resolve()
    files: list[JsonValue] = [
        {
            "path": path.relative_to(package_root).as_posix(),
            "content_hash": _content_hash(path),
        }
        for path in sorted(package_root.rglob("*.py"))
        if path.is_file()
    ]
    if not files:
        raise ValueError(f"Oracle implementation contains no Python files: {package_root}")
    return _ImplementationIdentity(
        oracle_version=__version__,
        python_file_count=len(files),
        source_hash=sha256_json(files),
    )


_FROZEN_IMPLEMENTATION_IDENTITY = _capture_implementation_identity(
    _DEFAULT_IMPLEMENTATION_ROOT
)


def check_implementation_identity() -> ImplementationIdentityCheck:
    try:
        current = _capture_implementation_identity(_DEFAULT_IMPLEMENTATION_ROOT)
    except (OSError, ValueError):
        current = None
    return ImplementationIdentityCheck(
        matches_frozen_snapshot=current == _FROZEN_IMPLEMENTATION_IDENTITY,
        frozen_source_hash=_FROZEN_IMPLEMENTATION_IDENTITY.source_hash,
        current_source_hash=current.source_hash if current is not None else None,
        frozen_python_file_count=_FROZEN_IMPLEMENTATION_IDENTITY.python_file_count,
        current_python_file_count=(
            current.python_file_count if current is not None else None
        ),
    )


def _implementation_manifest(root: Path | None) -> dict[str, JsonValue]:
    identity = (
        _FROZEN_IMPLEMENTATION_IDENTITY
        if root is None
        else _capture_implementation_identity(root)
    )
    return identity.manifest()


def _provider_routing_manifest(inputs: RuntimeInputs) -> dict[str, JsonValue]:
    routing = inputs.provider_routing
    credential = routing.vertex_adc_binding
    return {
        "vertex_project": routing.vertex_project,
        "vertex_location": routing.vertex_location,
        "vertex_quota_project": routing.vertex_quota_project,
        "vertex_credential_binding": (
            {
                "gcloud_path": str(credential.gcloud_path),
                "gcloud_content_hash": credential.gcloud_content_hash,
                "adc_locator_kind": credential.adc_locator_kind,
                "adc_source_fingerprint": credential.adc_source_fingerprint,
                "routing_environment_fingerprint": (
                    credential.routing_environment_fingerprint
                ),
                "principal_fingerprint": credential.principal_fingerprint,
            }
            if credential is not None
            else None
        ),
        "firecrawl_credential_fingerprint": (
            sha256_text(routing.firecrawl_api_key)
            if routing.firecrawl_api_key
            else None
        ),
    }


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
