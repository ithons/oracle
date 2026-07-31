from __future__ import annotations

from pathlib import Path

import pytest

from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.services.execution import (
    FileExecutionLease,
    OperationBusyError,
    execution_lease_path,
)


def test_file_execution_lease_excludes_other_forecast_processes(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    path = execution_lease_path(settings)
    assert path == tmp_path / "oracle.sqlite3.execution.lock"
    first = FileExecutionLease(path)
    second = FileExecutionLease(path)

    first.acquire()
    try:
        with pytest.raises(OperationBusyError, match="Another Oracle process"):
            second.acquire()
    finally:
        first.release()

    second.acquire()
    second.release()


def _settings(tmp_path: Path) -> Settings:
    return load_settings().model_copy(
        update={
            "database": DatabaseSettings(
                url=f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}"
            )
        }
    )
