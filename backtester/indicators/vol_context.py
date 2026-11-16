"""DVOL + realized-vol context for short-vol entry gates.

Loads synced Deribit BTC_DVOL from the data plane and builds a daily panel::

    dvol,
    rv7 / rv15 / rv30 / rv45 / rv60,
    vrp_7 / vrp_15 / vrp_30 / vrp_45 / vrp_60,
    vrp (= vrp_30), rv30 (alias),
    dvol_rank_60

Each ``rvN`` is Parkinson N-day annualised vol (%) from daily OHLC, shifted
by one calendar day so an intraday decision on date T only sees through T−1.
``vrp_N = dvol − rvN`` (vol points). Legacy ``vrp`` / ``rv30`` stay as the
30-day aliases so existing RichForce / RichDay gates are bit-stable.

DVOL is asof-joined (last print with timestamp ≤ decision day).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from backtester.core.paths import dvol_dir

logger = logging.getLogger(__name__)

_PARKINSON_DENOM = 4.0 * np.log(2.0)

# Default RV windows emitted on every vol_context panel (grid axes pick one).
RV_WINDOWS: Tuple[int, ...] = (7, 15, 30, 45, 60)


def load_dvol_series(root: Optional[Path] = None) -> pd.Series:
    """Load BTC_DVOL daily series (annualised IV %). Index: UTC midnight."""
    base = Path(root) if root is not None else dvol_dir()
    files = sorted(base.rglob("*.parquet"))
    if not files:
        logger.warning("vol_context: no DVOL parquets under %s", base)
        return pd.Series(dtype=float, name="dvol")

    parts: list[pd.DataFrame] = []
    for path in files:
        df = pd.read_parquet(path)
        if df.empty:
            continue
        parts.append(df)
    if not parts:
        return pd.Series(dtype=float, name="dvol")

    raw = pd.concat(parts, axis=0)
    if "value" in raw.columns:
        col = "value"
    elif "dvol" in raw.columns:
        col = "dvol"
    else:
        raise ValueError(f"DVOL parquet missing value/dvol columns: {list(raw.columns)}")

    if not isinstance(raw.index, pd.DatetimeIndex):
        # CryoQuant hive frames are indexed by timestamp
        if "timestamp" in raw.columns:
            raw = raw.set_index("timestamp")
        else:
            raise ValueError("DVOL parquet has no DatetimeIndex or timestamp column")

    s = raw[col].astype(float).sort_index()
    if s.index.tz is None:
        s.index = s.index.tz_localize("UTC")
    else:
        s.index = s.index.tz_convert("UTC")
    s = s[~s.index.duplicated(keep="last")].sort_index()
    s.name = "dvol"
    return s


def parkinson_rv_daily(
    ohlc: pd.DataFrame,
    window: int = 30,
    *,
    min_periods: Optional[int] = None,
) -> pd.Series:
    """N-day Parkinson RV annualised (%), causal shift(+1) on daily bars."""
    w = int(window)
    if w < 1:
        raise ValueError("window must be >= 1, got %r" % window)
    if min_periods is None:
        # Keep the historical RV30 floor of 10; shorter windows use ~1/3.
        min_periods = 10 if w >= 30 else max(5, w // 3)
    high = ohlc["high"].astype(float)
    low = ohlc["low"].astype(float)
    valid = (high > 0) & (low > 0) & (high >= low)
    park_var = pd.Series(np.nan, index=ohlc.index, dtype=float)
    park_var.loc[valid] = (
        (np.log(high.loc[valid] / low.loc[valid]) ** 2) / _PARKINSON_DENOM
    )
    rv = np.sqrt(
        park_var.rolling(w, min_periods=int(min_periods)).mean() * 365.0
    ) * 100.0
    return rv.shift(1).rename("rv%d" % w)


def parkinson_rv30_daily(ohlc: pd.DataFrame) -> pd.Series:
    """30-day Parkinson RV annualised (%), causal shift(+1) on daily bars."""
    return parkinson_rv_daily(ohlc, 30).rename("rv30")


def dvol_rank(series: pd.Series, lookback: int = 60) -> pd.Series:
    min_periods = max(5, lookback // 4)
    return series.rolling(lookback, min_periods=min_periods).rank(pct=True)


def _empty_vol_context_columns(
    windows: Sequence[int] = RV_WINDOWS,
) -> list[str]:
    cols = ["dvol"]
    for w in windows:
        cols.append("rv%d" % int(w))
        cols.append("vrp_%d" % int(w))
    cols.extend(["rv30", "vrp", "dvol_rank_60"])
    # de-dupe preserving order (rv30/vrp also appear as aliases)
    seen: set[str] = set()
    out: list[str] = []
    for c in cols:
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


def build_vol_context(
    df_raw: pd.DataFrame,
    *,
    dvol_root: Optional[Path] = None,
    rank_lookback: int = 60,
    rv_windows: Sequence[int] = RV_WINDOWS,
    **_params,
) -> pd.DataFrame:
    """Daily panel: dvol, rvN / vrp_N for each window, plus rv30/vrp aliases.

    ``df_raw`` should be daily (or resampleable) OHLCV with UTC DatetimeIndex.
    """
    windows = tuple(int(w) for w in rv_windows)
    if not windows:
        raise ValueError("rv_windows must be non-empty")
    for w in windows:
        if w < 1:
            raise ValueError("rv_windows entries must be >= 1, got %r" % (w,))

    if df_raw.empty:
        return pd.DataFrame(columns=_empty_vol_context_columns(windows))

    bars = df_raw.sort_index()
    if bars.index.tz is None:
        bars = bars.copy()
        bars.index = bars.index.tz_localize("UTC")

    # Resample to daily if intraday
    if len(bars) > 1:
        median_gap = bars.index.to_series().diff().median()
        if median_gap is not pd.NaT and median_gap < pd.Timedelta(hours=20):
            daily = bars.resample("1D").agg(
                {"open": "first", "high": "max", "low": "min", "close": "last"}
            ).dropna(subset=["close"])
        else:
            daily = bars[["open", "high", "low", "close"]].copy()
    else:
        daily = bars[["open", "high", "low", "close"]].copy()

    daily.index = daily.index.normalize()

    dvol = load_dvol_series(dvol_root)
    if not dvol.empty:
        dvol = dvol.copy()
        dvol.index = dvol.index.normalize()
        dvol = dvol[~dvol.index.duplicated(keep="last")].sort_index()

    out = pd.DataFrame(index=daily.index)
    if dvol.empty:
        out["dvol"] = np.nan
    else:
        # Union index asof: reindex DVOL onto daily calendar with forward-fill
        # from prior prints (causal: only past/present DVOL values).
        union = dvol.reindex(dvol.index.union(daily.index)).sort_index()
        filled = union.ffill()
        out["dvol"] = filled.reindex(daily.index)

    for w in windows:
        rv = parkinson_rv_daily(daily, w).reindex(daily.index)
        out["rv%d" % w] = rv
        out["vrp_%d" % w] = out["dvol"] - rv

    # Legacy aliases (RichForce / RichDay / prior strategies).
    if 30 in windows:
        out["vrp"] = out["vrp_30"]
    else:
        rv30 = parkinson_rv_daily(daily, 30).reindex(daily.index)
        out["rv30"] = rv30
        out["vrp"] = out["dvol"] - rv30

    out["dvol_rank_60"] = dvol_rank(out["dvol"], lookback=rank_lookback)
    return out


def lookup_vol_context(
    panel: pd.DataFrame | None, dt: datetime
) -> dict[str, float]:
    """Causal asof row for decision timestamp ``dt`` (UTC)."""
    empty = {
        "dvol": float("nan"),
        "rv30": float("nan"),
        "vrp": float("nan"),
        "dvol_rank_60": float("nan"),
    }
    for w in RV_WINDOWS:
        empty["rv%d" % w] = float("nan")
        empty["vrp_%d" % w] = float("nan")
    if panel is None or panel.empty:
        return empty
    ts = pd.Timestamp(dt)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    day = ts.normalize()
    idx = panel.index[panel.index <= day]
    if len(idx) == 0:
        return empty
    row = panel.loc[idx[-1]]
    out = dict(empty)
    for key in out:
        if key in row.index:
            out[key] = float(row.get(key, np.nan))
    # Also surface any extra numeric columns the panel may carry.
    for key in row.index:
        if key not in out:
            try:
                out[str(key)] = float(row.get(key, np.nan))
            except (TypeError, ValueError):
                continue
    return out
