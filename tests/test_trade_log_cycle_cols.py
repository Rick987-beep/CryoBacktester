"""Engine trade_log persists optional package/cycle metadata columns."""
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import numpy as np
import pytest

from backtester.core import engine as eng
from backtester.core.strategy_base import Trade
from backtester.inspect.load import TRADE_SCHEMA


UTC = timezone.utc


class _StubCycle:
    name = "stub_cycle_log"
    DATE_RANGE = ("2026-01-01", "2026-01-02")
    PARAM_GRID = {"x": [1]}

    def configure(self, params):
        self._done = False

    def reset(self):
        self._done = False

    def on_market_state(self, state):
        if self._done:
            return []
        self._done = True
        return [Trade(
            entry_time=state.dt,
            exit_time=state.dt,
            entry_spot=float(state.spot),
            exit_spot=float(state.spot),
            entry_price_usd=100.0,
            exit_price_usd=40.0,
            fees=5.0,
            pnl=80.0,
            triggered=False,
            exit_reason="take_profit_usd",
            exit_hour=0,
            entry_date=state.dt.strftime("%Y-%m-%d"),
            side="close",
            metadata={
                "pos_id": 1,
                "comment": "tp_usd",
                "cycle_pnl": 80.0,
                "option_pnl": 55.0,
                "perp_package_pnl": 25.0,
                "perp_fees_total": 3.5,
                "net_credit_usd": 100.0,
                "perp_trades": 4,
                "skip_open_fill": True,
            },
        )]

    def on_end(self, state):
        return []


def test_trade_schema_lists_cycle_columns():
    for col in (
        "comment", "cycle_pnl", "option_pnl", "perp_package_pnl",
        "perp_fees_total", "net_credit_usd", "perp_trades",
    ):
        assert col in TRADE_SCHEMA


def test_engine_writes_cycle_columns(monkeypatch):
    t0 = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)

    class _Replay:
        def __iter__(self):
            yield SimpleNamespace(
                dt=t0, spot=100_000.0, nav_usd=100_000.0, equity_usd=100_000.0,
                get_chain=lambda e: [], expiries=lambda: [],
                get_option=lambda *a, **k: None,
            )

        def __len__(self):
            return 1

    monkeypatch.setattr(eng, "_inject_indicators", lambda *a, **k: None)
    monkeypatch.setattr(eng._cfg.simulation, "account_size_usd", 100_000.0)
    df, _k, _nav, _fin, _fills = eng.run_grid_full(
        _StubCycle, {"x": [1]}, _Replay(), progress=False,
    )
    assert "cycle_pnl" in df.columns
    row = df.iloc[0]
    assert float(row.cycle_pnl) == pytest.approx(80.0)
    assert float(row.option_pnl) == pytest.approx(55.0)
    assert float(row.perp_package_pnl) == pytest.approx(25.0)
    assert float(row.perp_fees_total) == pytest.approx(3.5)
    assert float(row.net_credit_usd) == pytest.approx(100.0)
    assert int(row.perp_trades) == 4
    assert row.comment == "tp_usd"


def test_engine_nan_when_metadata_absent(monkeypatch):
    t0 = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)

    class _Bare:
        name = "stub_bare"
        DATE_RANGE = ("2026-01-01", "2026-01-02")
        PARAM_GRID = {"x": [1]}

        def configure(self, params):
            self._done = False

        def reset(self):
            self._done = False

        def on_market_state(self, state):
            if self._done:
                return []
            self._done = True
            return [Trade(
                entry_time=state.dt, exit_time=state.dt,
                entry_spot=1.0, exit_spot=1.0,
                entry_price_usd=1.0, exit_price_usd=0.0,
                fees=0.0, pnl=1.0, triggered=False,
                exit_reason="end_of_data", exit_hour=0,
                entry_date="2026-02-01", side="close",
                metadata={"pos_id": 1},
            )]

        def on_end(self, state):
            return []

    class _Replay:
        def __iter__(self):
            yield SimpleNamespace(
                dt=t0, spot=100_000.0, nav_usd=100_000.0, equity_usd=100_000.0,
                get_chain=lambda e: [], expiries=lambda: [],
                get_option=lambda *a, **k: None,
            )

        def __len__(self):
            return 1

    monkeypatch.setattr(eng, "_inject_indicators", lambda *a, **k: None)
    monkeypatch.setattr(eng._cfg.simulation, "account_size_usd", 100_000.0)
    df, *_ = eng.run_grid_full(_Bare, {"x": [1]}, _Replay(), progress=False)
    assert np.isnan(float(df.iloc[0].cycle_pnl))
    assert int(df.iloc[0].perp_trades) == -1
