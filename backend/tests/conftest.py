"""Shared pytest fixtures for deterministic backend test runs."""

from __future__ import annotations

import pytest

from app import main as app_main
from app.engine.scheduler import UpdateScheduler


class _NoopStartUpdateScheduler(UpdateScheduler):
    """Keep scheduler queries real in create_app() without firing wall-clock catch-up jobs during tests."""

    def start(self) -> None:
        return None


@pytest.fixture(autouse=True)
def _disable_app_wallclock_scheduler(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_main, "UpdateScheduler", _NoopStartUpdateScheduler)
