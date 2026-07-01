from __future__ import annotations

from pathlib import Path

import pytest

from oracle.forecasting.roster import AgentRosterError, load_agent_roster
from oracle.forecasting.schemas import AgentRole


def test_load_agent_roster_from_toml(tmp_path: Path) -> None:
    path = tmp_path / "agents.toml"
    path.write_text(
        """
[[agents]]
id = "custom_base"
name = "Custom base-rate forecaster"
role = "base_rate"
weight = 1.2
""".strip(),
        encoding="utf-8",
    )

    agents = load_agent_roster(path)

    assert len(agents) == 1
    assert agents[0].agent_id == "custom_base"
    assert agents[0].role is AgentRole.BASE_RATE
    assert agents[0].weight == 1.2


def test_load_agent_roster_rejects_duplicate_ids(tmp_path: Path) -> None:
    path = tmp_path / "agents.toml"
    path.write_text(
        """
[[agents]]
id = "duplicate"
name = "One"
role = "base_rate"

[[agents]]
id = "duplicate"
name = "Two"
role = "skeptic"
""".strip(),
        encoding="utf-8",
    )

    with pytest.raises(AgentRosterError, match="duplicate agent id"):
        load_agent_roster(path)
