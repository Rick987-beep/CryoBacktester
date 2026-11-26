"""Engine NAV / max DD uses mark MTM — not executable bid/ask.

Reported combo max_dd_pct is built from nav_high/nav_low.  Those come from
_open_unrealized_pnl → price_legs(mode="mark").  Strategy exit price_mode
(e.g. executable TP) must not poison that path via _last_reprice_* cache.
See docs/repricing_illiquid_book.md.
"""
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pandas as pd
import pytest

from backtester.core.market_replay import OptionQuote
from backtester.core.results import equity_metrics
from backtester.core.strategy_base import OpenPosition, price_legs


UTC = timezone.utc
SPOT = 80_000.0
ACCOUNT = 100_000.0


def _quote(**kwargs) -> OptionQuote:
    base = dict(
        strike=70_000.0,
        is_call=True,
        expiry="4SEP26",
        bid=0.05,
        ask=0.25,
        mark=0.10,
        mark_iv=50.0,
        delta=0.5,
        spot=SPOT,
    )
    base.update(kwargs)
    return OptionQuote(**base)


def _state(dt, quotes):
    def get_option(expiry, strike, is_call):
        return quotes.get((str(expiry), float(strike), bool(is_call)))

    return SimpleNamespace(dt=dt, spot=SPOT, get_option=get_option)


def _short_call_pos(*, entry_btc=0.10, fees=0.0) -> OpenPosition:
    return OpenPosition(
        legs=[{
            "expiry": "4SEP26",
            "strike": 70_000.0,
            "is_call": True,
            "side": "sell",
            "qty": 1.0,
            "price_btc": entry_btc,
            "entry_price": entry_btc,
            "entry_spot": SPOT,
        }],
        entry_time=datetime(2026, 8, 17, tzinfo=UTC),
        entry_spot=SPOT,
        entry_price_usd=entry_btc * SPOT,
        fees_open=fees,
        metadata={"direction": "sell", "expiry": "4SEP26", "leg_type": "call"},
    )


class _HoldStrategy:
    """Holds one short call for the whole replay; optional executable reprice."""

    def __init__(self):
        self._positions = []
        self._poison_executable = False

    def configure(self, params):
        self._poison_executable = bool(params.get("poison_executable", False))
        self._positions = [_short_call_pos()]

    def on_market_state(self, state):
        if self._poison_executable and self._positions:
            # Mimic a TP check: leaves executable values in _last_reprice_*.
            price_legs(state, self._positions[0], mode="executable")
        return []

    def on_end(self, state):
        return []

    def reset(self):
        self._positions = []


def _two_day_replay(quotes):
    """Two calendar days, one bar each — enough for nav_daily + max DD."""
    states = [
        _state(datetime(2026, 5, 1, 12, 0, tzinfo=UTC), quotes),
        _state(datetime(2026, 5, 2, 12, 0, tzinfo=UTC), quotes),
    ]

    class _Replay:
        def __iter__(self):
            return iter(states)

        def __len__(self):
            return len(states)

    return _Replay(), states


@pytest.fixture
def eng(monkeypatch):
    from backtester.core import engine as eng_mod

    monkeypatch.setattr(eng_mod, "_inject_indicators", lambda *a, **k: None)
    monkeypatch.setattr(eng_mod._cfg.simulation, "account_size_usd", ACCOUNT)
    return eng_mod


def test_open_unrealized_uses_mark_not_wide_ask(eng):
    """Wide ask would inflate short liability under executable; mark stays fair."""
    # mark=0.10 → close cost 0.10*80k = 8_000; entry 0.10*80k → unrealized 0 (fees 0)
    # ask=0.40 → executable close 32_000 → unrealized −24_000
    quotes = {
        ("4SEP26", 70_000.0, True): _quote(bid=0.05, ask=0.40, mark=0.10),
    }
    pos = _short_call_pos(entry_btc=0.10)
    strat = SimpleNamespace(_positions=[pos])
    state = _state(datetime(2026, 5, 1, 12, 0, tzinfo=UTC), quotes)

    mark_pkg = price_legs(state, pos, mode="mark")
    exec_pkg = price_legs(state, pos, mode="executable")
    assert mark_pkg == pytest.approx(0.10 * SPOT)
    assert exec_pkg == pytest.approx(0.40 * SPOT)

    # Poison cache with executable, then engine must still report mark PnL.
    price_legs(state, pos, mode="executable")
    assert pos._last_reprice_usd == pytest.approx(exec_pkg)

    pnl = eng._open_unrealized_pnl(strat, state, {})
    assert pnl == pytest.approx(0.0, abs=1e-6)


def test_run_grid_full_nav_and_max_dd_are_mark_based(eng):
    """nav_* and equity_metrics max_dd ignore a same-tick executable TP reprice."""
    # Day 1: mark = entry → flat open PnL. Day 2: mark doubles → short loses mark*spot.
    quotes_d1 = {
        ("4SEP26", 70_000.0, True): _quote(bid=0.05, ask=0.50, mark=0.10),
    }
    quotes_d2 = {
        ("4SEP26", 70_000.0, True): _quote(bid=0.05, ask=0.50, mark=0.20),
    }
    states = [
        _state(datetime(2026, 5, 1, 12, 0, tzinfo=UTC), quotes_d1),
        _state(datetime(2026, 5, 2, 12, 0, tzinfo=UTC), quotes_d2),
    ]

    class _Replay:
        def __iter__(self):
            return iter(states)

        def __len__(self):
            return len(states)

    df, keys, nav_daily, final_nav, _fills = eng._run_grid_full_combos(
        _HoldStrategy,
        [{"poison_executable": True}],
        _Replay(),
        progress=False,
    )
    assert len(keys) == 1
    assert df.empty  # hold-only strategy — no closes

    nav = nav_daily.sort_values("date")
    assert list(nav["date"].astype(str)) == ["2026-05-01", "2026-05-02"]

    # Mark unrealized day1: 0 → NAV = 100k; day2: entry 8k − mark 16k = −8k → NAV 92k
    assert float(nav.iloc[0]["nav_close"]) == pytest.approx(ACCOUNT, rel=1e-9)
    assert float(nav.iloc[1]["nav_close"]) == pytest.approx(ACCOUNT - 8_000.0, rel=1e-9)
    # Executable would have been much worse (ask 0.50 → −32k open on day2).
    assert float(nav.iloc[1]["nav_low"]) == pytest.approx(ACCOUNT - 8_000.0, rel=1e-9)

    metrics = equity_metrics(
        pd.DataFrame(),
        capital=ACCOUNT,
        nav_daily_combo=nav,
        date_from="2026-05-01",
        date_to="2026-05-02",
    )
    assert metrics is not None
    # Peak 100k → trough 92k → 8% intraday max DD
    assert metrics["max_dd_pct"] == pytest.approx(8.0, abs=1e-6)


def test_run_single_nav_usd_is_mark(eng):
    quotes = {
        ("4SEP26", 70_000.0, True): _quote(bid=0.01, ask=0.50, mark=0.10),
    }
    replay, states = _two_day_replay(quotes)
    eng.run_single(_HoldStrategy, {"poison_executable": True}, replay)
    # Flat mark PnL on both days (entry mark = current mark).
    assert states[0].nav_usd == pytest.approx(ACCOUNT)
    assert states[1].nav_usd == pytest.approx(ACCOUNT)
