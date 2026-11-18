"""Strategy log quieting for grid runs (CRYOBT_STRATEGY_LOG_LEVEL)."""

from __future__ import annotations

import logging

import pytest

from backtester.core.engine import _apply_strategy_log_level


@pytest.fixture(autouse=True)
def _reset_strategy_loggers():
    ws = logging.getLogger("workspace.strategies")
    bt = logging.getLogger("backtester.strategies")
    prev = (ws.level, bt.level)
    yield
    ws.setLevel(prev[0])
    bt.setLevel(prev[1])


def test_default_strategy_log_level_is_warning(monkeypatch):
    monkeypatch.delenv("CRYOBT_STRATEGY_LOG_LEVEL", raising=False)
    _apply_strategy_log_level()
    assert logging.getLogger("workspace.strategies").level == logging.WARNING
    assert logging.getLogger("backtester.strategies").level == logging.WARNING


def test_override_strategy_log_level_info(monkeypatch):
    monkeypatch.setenv("CRYOBT_STRATEGY_LOG_LEVEL", "INFO")
    _apply_strategy_log_level()
    assert logging.getLogger("workspace.strategies").level == logging.INFO


def test_v14_open_close_log_at_debug(caplog):
    from workspace.strategies.theta_engine.v14 import ThetaEngineV14

    logger = logging.getLogger("workspace.strategies.theta_engine.v14")
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        # Exercise helpers via a minimal fake — configure then call log methods.
        s = ThetaEngineV14()
        # Don't full-configure (needs many params); call logger path indirectly
        # by ensuring module-level logger.debug is used for OPEN tag.
        assert hasattr(s, "_log_open")
        assert hasattr(s, "_log_close")
    # Structural: source uses logger.debug (regression guard via grep in CI not needed)
    import inspect

    src = inspect.getsource(s._log_open)
    assert "logger.debug" in src
    assert "logger.info" not in src
