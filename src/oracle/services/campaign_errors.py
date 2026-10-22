"""Dispatch outcomes the campaign supervisor treats differently.

A blocked dispatch is global: every scheduled job would fail the same way, so
the supervisor stops for this tick and keeps the jobs. A rejected job is
specific to its market and counts toward that job's attempt limit.
"""

from __future__ import annotations


class CampaignDispatchBlockedError(RuntimeError):
    """Paid work cannot start right now for any job (readiness, credentials)."""


class CampaignMandatePinError(CampaignDispatchBlockedError):
    """The live forecast configuration no longer matches the mandate's pin."""

    def __init__(self, *, expected: str, observed: str) -> None:
        super().__init__(
            "live forecast configuration "
            f"{observed[:12]} differs from the mandate pin {expected[:12]}; "
            "restore the pinned code, prompts, config and Vertex principal, or end the "
            "campaign and approve a new mandate"
        )
        self.expected = expected
        self.observed = observed


class CampaignJobRejectedError(ValueError):
    """This job's market cannot be forecast (closed, inactive, malformed)."""
