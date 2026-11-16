"""vol_context multi-window RV / VRP panel."""

from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pandas as pd

from backtester.indicators.vol_context import (
    RV_WINDOWS,
    build_vol_context,
    lookup_vol_context,
    parkinson_rv_daily,
    parkinson_rv30_daily,
)


def _ohlc(n: int = 120, start: str = "2025-08-01") -> pd.DataFrame:
    idx = pd.date_range(start, periods=n, freq="D", tz="UTC")
    # Mild high/low range so Parkinson RV is defined and finite.
    close = pd.Series(np.linspace(100_000.0, 110_000.0, n), index=idx)
    high = close * 1.01
    low = close * 0.99
    open_ = close.shift(1).fillna(close.iloc[0])
    return pd.DataFrame(
        {"open": open_, "high": high, "low": low, "close": close},
        index=idx,
    )


class TestParkinsonWindows:
    def test_rv30_wrapper_matches_generic(self):
        ohlc = _ohlc()
        a = parkinson_rv30_daily(ohlc)
        b = parkinson_rv_daily(ohlc, 30)
        pd.testing.assert_series_equal(a, b, check_names=False)

    def test_shorter_window_reacts_faster(self):
        ohlc = _ohlc()
        # Spike the last 5 highs so RV7 moves more than RV30.
        ohlc.loc[ohlc.index[-5]:, "high"] = ohlc["close"] * 1.08
        rv7 = parkinson_rv_daily(ohlc, 7)
        rv30 = parkinson_rv_daily(ohlc, 30)
        assert float(rv7.iloc[-1]) > float(rv30.iloc[-1])


class TestBuildPanel:
    def test_emits_vrp_columns_and_legacy_alias(self):
        panel = build_vol_context(_ohlc(), dvol_root="/nonexistent")
        for w in RV_WINDOWS:
            assert "rv%d" % w in panel.columns
            assert "vrp_%d" % w in panel.columns
        assert "rv30" in panel.columns
        assert "vrp" in panel.columns
        # With no DVOL, vrp aliases are NaN but columns exist.
        assert panel["vrp"].isna().all()
        # When dvol is NaN, vrp_30 == vrp alias shape still holds.
        pd.testing.assert_series_equal(
            panel["vrp"], panel["vrp_30"], check_names=False
        )

    def test_lookup_includes_window_keys(self):
        panel = build_vol_context(_ohlc(), dvol_root="/nonexistent")
        ctx = lookup_vol_context(
            panel, datetime(2025, 10, 15, 16, 0, tzinfo=timezone.utc)
        )
        for w in RV_WINDOWS:
            assert "vrp_%d" % w in ctx
            assert "rv%d" % w in ctx
        assert "vrp" in ctx and "rv30" in ctx
        assert 45 in RV_WINDOWS and 60 in RV_WINDOWS
