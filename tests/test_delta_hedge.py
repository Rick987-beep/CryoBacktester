"""Product tests for SignalPlus-style DynamicDeltaHedge."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest

from backtester.core.config import cfg
from backtester.core.delta_hedge import (
    DDHBands,
    DynamicDeltaHedge,
    PerpBook,
    fill_price,
)
from backtester.core.pricing import deribit_perp_fee

UTC = timezone.utc
SPOT = 100_000.0
T0 = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)


def _book(**band_kw) -> DynamicDeltaHedge:
    n = [0]

    def _id():
        n[0] += 1
        return n[0]

    bands = DDHBands(
        lower_limit=float(band_kw.get("lower_limit", -0.10)),
        upper_limit=float(band_kw.get("upper_limit", 0.10)),
        target=float(band_kw.get("target", 0.0)),
        lower_tolerance=float(band_kw.get("lower_tolerance", -0.02)),
        upper_tolerance=float(band_kw.get("upper_tolerance", 0.02)),
    )
    book = DynamicDeltaHedge()
    book.configure(
        enabled=True,
        half_spread_usd=0.5,
        bands=bands,
        next_pos_id=_id,
    )
    return book


class TestVip1FeesConfig:
    def test_active_tier_is_vip1_perp_taker(self):
        assert cfg.fees.model == "deribit_vip1"
        assert cfg.fees.perp_taker_rate == pytest.approx(0.00035)

    def test_deribit_perp_fee_uses_config_rate(self):
        notional = 80_000.5
        assert deribit_perp_fee(notional) == pytest.approx(
            cfg.fees.perp_taker_rate * notional
        )


class TestFillPrice:
    def test_adverse_half_spread(self):
        assert fill_price(SPOT, buy=True, half_spread_usd=0.5) == pytest.approx(
            SPOT + 0.5
        )
        assert fill_price(SPOT, buy=False, half_spread_usd=0.5) == pytest.approx(
            SPOT - 0.5
        )


class TestDDHBands:
    def test_idle_inside_red_band(self):
        book = _book()
        # option δ = 0, flat perp → net 0 inside ±0.10
        assert book.maybe_rehedge(option_delta_btc=0.05, mid=SPOT, dt=T0) == []
        assert book.qty == 0.0

    def test_triggers_at_upper_limit_and_lands_at_target(self):
        book = _book()
        # net = 0.10 + 0 = 0.10 → at/outside upper → trade to target 0
        # wait: condition is lo < net < hi, so net==0.10 is NOT inside → triggers
        trades = book.maybe_rehedge(option_delta_btc=0.10, mid=SPOT, dt=T0)
        assert trades
        assert book.qty == pytest.approx(-0.10)  # target - option = 0 - 0.10
        assert book.net_delta_btc(0.10) == pytest.approx(0.0)

    def test_triggers_below_lower_limit(self):
        book = _book()
        trades = book.maybe_rehedge(option_delta_btc=-0.15, mid=SPOT, dt=T0)
        assert trades
        assert book.qty == pytest.approx(0.15)
        assert book.net_delta_btc(-0.15) == pytest.approx(0.0)

    def test_asymmetric_target(self):
        book = _book(lower_limit=-1.0, upper_limit=1.0, target=0.25)
        trades = book.maybe_rehedge(option_delta_btc=1.0, mid=SPOT, dt=T0)
        assert trades
        # target - net = 0.25 - 1.0 = -0.75 → qty = -0.75
        assert book.qty == pytest.approx(-0.75)
        assert book.net_delta_btc(1.0) == pytest.approx(0.25)

    def test_invalid_bands_raise(self):
        with pytest.raises(ValueError):
            DDHBands(lower_limit=0.1, upper_limit=-0.1)


class TestFeesAndBalanceCash:
    def test_open_and_close_both_pay_vip1_taker(self):
        book = _book()
        opens = book.trade(1.0, SPOT, dt=T0, reason="open")
        px_buy = fill_price(SPOT, buy=True, half_spread_usd=0.5)
        fee_open = deribit_perp_fee(px_buy)
        assert len(opens) == 1
        assert opens[0].fees == pytest.approx(fee_open)
        leg_o = opens[0].metadata["legs"][0]
        assert leg_o["fee_usd_open"] == pytest.approx(fee_open)
        assert leg_o["balance_cash_usd"] == pytest.approx(-fee_open)
        # fee_btc round-trip
        assert leg_o["fee_btc_open"] * SPOT == pytest.approx(fee_open)

        closes = book.trade(-1.0, SPOT, dt=T0, reason="flat")
        px_sell = fill_price(SPOT, buy=False, half_spread_usd=0.5)
        fee_close = deribit_perp_fee(px_sell)
        assert closes[0].fees == pytest.approx(fee_close)
        leg_c = closes[0].metadata["legs"][0]
        assert leg_c["fee_usd_close"] == pytest.approx(fee_close)
        # long: realized = (exit - entry) * qty
        realized = (px_sell - px_buy) * 1.0
        assert leg_c["balance_cash_usd"] == pytest.approx(realized - fee_close)
        assert book.fees_total == pytest.approx(fee_open + fee_close)
        assert abs(book.qty) < 1e-12

    def test_open_balance_cash_is_not_full_notional(self):
        book = _book()
        tr = book.trade(-0.5, SPOT, dt=T0, reason="open")[0]
        bal = tr.metadata["legs"][0]["balance_cash_usd"]
        notional = 0.5 * fill_price(SPOT, buy=False, half_spread_usd=0.5)
        assert abs(bal) < 100.0  # fee-sized
        assert abs(bal) < notional * 0.01


class TestBlueprintLegs:
    def test_vintage_side_and_skip_trade_log(self):
        book = _book()
        opens = book.trade(-1.0, SPOT, dt=T0, reason="open")
        assert opens[0].metadata["legs"][0]["side"] == "sell"
        assert opens[0].metadata.get("skip_trade_log") is True
        assert opens[0].metadata.get("ddh") is True
        closes = book.trade(+1.0, SPOT, dt=T0, reason="flat")
        assert closes[0].side == "close"
        assert closes[0].metadata["legs"][0]["side"] == "sell"

    def test_flip_splits_close_then_open(self):
        book = _book()
        book.trade(1.0, SPOT, dt=T0, reason="open")
        first = book.pos_id
        flipped = book.trade(-1.5, SPOT, dt=T0, reason="flip")
        assert [t.side for t in flipped] == ["close", "open"]
        assert flipped[0].metadata["pos_id"] == first
        assert flipped[1].metadata["pos_id"] != first
        assert book.qty == pytest.approx(-0.5)

    def test_perp_book_alias(self):
        assert PerpBook is DynamicDeltaHedge


class TestEngineBalanceCashOverride:
    def test_running_balance_uses_balance_cash_usd(self, monkeypatch):
        """Open short perp must not inflate cash by full notional."""
        from backtester.core import engine as eng
        from backtester.core.strategy_base import Trade

        class _Stub:
            name = "ddh_bal_stub"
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
                px = fill_price(state.spot, buy=False, half_spread_usd=0.5)
                fee = deribit_perp_fee(1.0 * px)
                fee_btc = fee / state.spot / 1.0
                price_btc = px / state.spot
                leg = {
                    "contract": "BTC-PERPETUAL",
                    "strike": 0.0,
                    "is_call": False,
                    "expiry": "PERP",
                    "side": "sell",
                    "qty": 1.0,
                    "price_btc": price_btc,
                    "entry_price": price_btc,
                    "entry_price_usd": px,
                    "entry_spot": float(state.spot),
                    "fee_btc_open": fee_btc,
                    "fee_usd_open": fee,
                    "balance_cash_usd": -fee,
                }
                return [Trade(
                    entry_time=state.dt,
                    exit_time=state.dt,
                    entry_spot=float(state.spot),
                    exit_spot=float(state.spot),
                    entry_price_usd=px,
                    exit_price_usd=0.0,
                    fees=fee,
                    pnl=0.0,
                    triggered=False,
                    exit_reason="",
                    exit_hour=0,
                    entry_date=state.dt.strftime("%Y-%m-%d"),
                    side="open",
                    metadata={
                        "pos_id": 1,
                        "legs": [leg],
                        "skip_trade_log": True,
                        "comment": "stub perp open",
                    },
                )]

            def on_end(self, state):
                return []

        t0 = T0

        class _Replay:
            def __iter__(self):
                from types import SimpleNamespace
                yield SimpleNamespace(
                    dt=t0, spot=SPOT, nav_usd=100_000.0, equity_usd=100_000.0,
                    get_chain=lambda e: [], expiries=lambda: [],
                    get_option=lambda *a, **k: None,
                )

            def __len__(self):
                return 1

        monkeypatch.setattr(eng, "_inject_indicators", lambda *a, **k: None)
        monkeypatch.setattr(eng._cfg.simulation, "account_size_usd", 100_000.0)
        _df, _k, _nav, _fin, fills = eng.run_grid_full(
            _Stub, {"x": [1]}, _Replay(), progress=False,
        )
        assert fills is not None and not fills.empty
        row = fills.iloc[0]
        assert row["contract"] == "BTC-PERPETUAL"
        # Full notional would push balance to ~200k; settled path stays ~100k − fee
        assert float(row["balance_usd"]) == pytest.approx(
            100_000.0 - float(row["fee_usd"]), abs=0.05,
        )
        assert float(row["balance_usd"]) < 100_100.0
        assert float(row["amount_usd"]) > 50_000.0  # blotter still shows notional
