"""Dynamic Delta Hedge (DDH) — SignalPlus-style bands + BTC-PERPETUAL book.

Reusable product-plane overlay for strategies that keep option books near a
delta target by trading Deribit ``BTC-PERPETUAL``.

SignalPlus DDH (see SignalPlus tutorial)
----------------------------------------
* ``net_delta_btc = option_delta_btc + perp_qty``
* **Red band** (``lower_limit`` / ``upper_limit``): hedge fires when net is
  at or outside either limit.
* **Target** (default ``0``): after a trigger, one taker clip moves net to
  ``target`` (``trade_qty = target - net``).
* **Green band** (``lower_tolerance`` / ``upper_tolerance``): kept for API
  parity; v1 instant path hedges to target (Lite / market analogue).

Not modeled: funding, basis, staged limit→market ladders, maker rebates,
per-order clip size, open-order timeout. Cooldown / TP / occupancy stay
**strategy-owned**.

Blueprint / engine contract
---------------------------
Emits ``Trade`` objects with blueprint-legal legs:

* ``Trade.side`` = ``"open"`` | ``"close"``
* ``leg["side"]`` = **vintage open direction** (engine flips on close)
* ``price_btc = fill_usd / mid`` so blotter ``amount_usd`` = adverse notional
* ``fee_btc_open`` / ``fee_btc_close`` = VIP1 taker via ``deribit_perp_fee``
  (``config.toml`` ``[fees].perp_taker_rate``, 3.5 bps when VIP1 is active)
* Both open **and** close clips pay taker fee
* ``metadata["skip_trade_log"]=True`` — fills only; strategies bank package
  hedge PnL into option closes
* ``leg["balance_cash_usd"]`` — settled cash only (open: −fee; close:
  realized − fee). Engine applies this instead of full notional.

Fees always come from global ``[fees]`` helpers — never hard-code rates here.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from backtester.core.pricing import deribit_perp_fee
from backtester.core.strategy_base import Trade

logger = logging.getLogger(__name__)

CONTRACT = "BTC-PERPETUAL"
DEFAULT_HALF_SPREAD_USD = 0.50  # ≈ $1 full spread


@dataclass(frozen=True)
class DDHBands:
    """SignalPlus-style account-delta bands in BTC units."""

    lower_limit: float
    upper_limit: float
    target: float = 0.0
    lower_tolerance: float = 0.0
    upper_tolerance: float = 0.0

    def __post_init__(self) -> None:
        if self.lower_limit >= self.upper_limit:
            raise ValueError(
                "DDHBands: lower_limit must be < upper_limit "
                "(got %s >= %s)" % (self.lower_limit, self.upper_limit)
            )
        if not (self.lower_limit <= self.target <= self.upper_limit):
            raise ValueError(
                "DDHBands: target %s must lie within [%s, %s]"
                % (self.target, self.lower_limit, self.upper_limit)
            )


def fill_price(mid: float, *, buy: bool, half_spread_usd: float) -> float:
    """Adverse USD fill vs mid by a fixed half-spread (Deribit-like)."""
    mid = float(mid)
    if mid <= 0:
        return 0.0
    half = max(0.0, float(half_spread_usd))
    return mid + half if buy else mid - half


def default_bands() -> DDHBands:
    """Symmetric ±0.10 trigger around target 0, ± ±0.02 (API only in v1)."""
    return DDHBands(
        lower_limit=-0.10,
        upper_limit=0.10,
        target=0.0,
        lower_tolerance=-0.02,
        upper_tolerance=0.02,
    )


class DynamicDeltaHedge:
    """Stateful BTC-PERPETUAL book with SignalPlus DDH band triggers."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.qty = 0.0
        self.cash_flows = 0.0
        self.fees_total = 0.0
        self.n_trades = 0
        self.pos_id: Optional[int] = None
        self.vintage_side: Optional[str] = None  # "buy"|"sell"
        self._avg_entry_usd: Optional[float] = None
        self.half_spread_usd = DEFAULT_HALF_SPREAD_USD
        self.bands = default_bands()
        self.enabled = True
        self._next_pos_id: Callable[[], int] = lambda: 0

    def configure(
        self,
        *,
        enabled: bool,
        half_spread_usd: float,
        next_pos_id: Callable[[], int],
        bands: Optional[DDHBands] = None,
        # Convenience kwargs (used when bands= is omitted)
        lower_limit: Optional[float] = None,
        upper_limit: Optional[float] = None,
        target: Optional[float] = None,
        lower_tolerance: Optional[float] = None,
        upper_tolerance: Optional[float] = None,
    ) -> None:
        self.reset()
        self.enabled = bool(enabled)
        self.half_spread_usd = float(half_spread_usd)
        self._next_pos_id = next_pos_id
        if bands is not None:
            self.bands = bands
        else:
            base = default_bands()
            self.bands = DDHBands(
                lower_limit=float(
                    base.lower_limit if lower_limit is None else lower_limit
                ),
                upper_limit=float(
                    base.upper_limit if upper_limit is None else upper_limit
                ),
                target=float(base.target if target is None else target),
                lower_tolerance=float(
                    base.lower_tolerance
                    if lower_tolerance is None
                    else lower_tolerance
                ),
                upper_tolerance=float(
                    base.upper_tolerance
                    if upper_tolerance is None
                    else upper_tolerance
                ),
            )

    def mark_pnl(self, mid: float) -> float:
        """Unrealized + unbanked overlay PnL at mid (VIP1 fees deducted)."""
        if not self.enabled and abs(self.qty) < 1e-12:
            return 0.0
        return self.cash_flows + self.qty * float(mid) - self.fees_total

    def clear_accounting(self) -> None:
        """Zero cash/fees after package PnL was banked into an option close.

        Keeps ``enabled`` / spread / bands / ``next_pos_id``. Call only when
        flat (``qty≈0``) so NAV overlay does not double-count realized hedge PnL.
        """
        self.qty = 0.0
        self.cash_flows = 0.0
        self.fees_total = 0.0
        self.pos_id = None
        self.vintage_side = None
        self._avg_entry_usd = None

    def net_delta_btc(self, option_delta_btc: float) -> float:
        return float(option_delta_btc) + float(self.qty)

    def maybe_rehedge(
        self,
        *,
        option_delta_btc: float,
        mid: float,
        dt: Any,
        reason: str = "ddh_rehedge",
    ) -> List[Trade]:
        """Fire when net δ is outside red band; trade so net → target."""
        if not self.enabled or mid <= 0:
            return []
        net = self.net_delta_btc(option_delta_btc)
        lo = float(self.bands.lower_limit)
        hi = float(self.bands.upper_limit)
        if lo < net < hi:
            return []
        trade_qty = float(self.bands.target) - net
        return self.trade(trade_qty, mid, dt=dt, reason=reason)

    def flatten(self, mid: float, *, dt: Any, reason: str) -> List[Trade]:
        if abs(self.qty) < 1e-12 or mid <= 0:
            return []
        return self.trade(-self.qty, mid, dt=dt, reason=reason)

    def trade(
        self,
        delta_qty: float,
        mid: float,
        *,
        dt: Any,
        reason: str,
    ) -> List[Trade]:
        """Apply a qty change; split sign-flips into flatten then open."""
        if abs(delta_qty) < 1e-12 or mid <= 0:
            return []
        out: List[Trade] = []
        remaining = float(delta_qty)
        if abs(self.qty) > 1e-12 and (self.qty * remaining) < 0:
            flatten = -self.qty
            out.append(self._emit(flatten, mid, dt=dt, reason=reason))
            remaining -= flatten
        if abs(remaining) < 1e-12:
            return out
        out.append(self._emit(remaining, mid, dt=dt, reason=reason))
        return out

    def _emit(self, delta_qty: float, mid: float, *, dt: Any, reason: str) -> Trade:
        action_buy = delta_qty > 0
        px = fill_price(mid, buy=action_buy, half_spread_usd=self.half_spread_usd)
        qty = abs(float(delta_qty))
        notional = qty * px
        # VIP1 (or active tier) taker — every open AND close clip.
        fee_usd = float(deribit_perp_fee(notional))
        fee_btc_per = (fee_usd / float(mid) / qty) if (mid > 0 and qty > 0) else 0.0
        price_btc = px / float(mid) if mid > 0 else 1.0
        action = "buy" if action_buy else "sell"

        prev_qty = float(self.qty)
        was_flat = abs(prev_qty) < 1e-12

        self.cash_flows -= float(delta_qty) * px
        self.fees_total += fee_usd
        self.qty += float(delta_qty)
        self.n_trades += 1
        now_flat = abs(self.qty) < 1e-12

        if was_flat:
            event = "open"
            self.pos_id = self._next_pos_id()
            self.vintage_side = "buy" if self.qty > 0 else "sell"
            self._avg_entry_usd = px
            balance_cash_usd = -fee_usd
            partial = False
        elif now_flat or (prev_qty * self.qty > 0 and abs(self.qty) < abs(prev_qty) - 1e-12):
            event = "close"
            partial = not now_flat
            avg = float(self._avg_entry_usd if self._avg_entry_usd is not None else px)
            if self.vintage_side == "buy":
                realized = (px - avg) * qty
            else:
                realized = (avg - px) * qty
            balance_cash_usd = realized - fee_usd
            if now_flat:
                self._avg_entry_usd = None
        else:
            # scale-up same direction
            event = "open"
            partial = False
            old_abs = abs(prev_qty)
            new_abs = abs(self.qty)
            prev_avg = float(
                self._avg_entry_usd if self._avg_entry_usd is not None else px
            )
            self._avg_entry_usd = (
                (prev_avg * old_abs + px * qty) / new_abs if new_abs > 0 else px
            )
            balance_cash_usd = -fee_usd

        if self.pos_id is None:
            self.pos_id = self._next_pos_id()
        if self.vintage_side is None:
            self.vintage_side = "buy" if self.qty > 0 else "sell"

        leg_side = self.vintage_side
        leg: Dict[str, Any] = {
            "contract": CONTRACT,
            "strike": 0.0,
            "is_call": False,
            "expiry": "PERP",
            "side": leg_side,
            "qty": qty,
            "price_btc": price_btc,
            "entry_price": price_btc,
            "entry_price_usd": notional,
            "entry_spot": float(mid),
            "fill_price_usd": px,
            "mid_usd": float(mid),
            "half_spread_usd": self.half_spread_usd,
            "balance_cash_usd": float(balance_cash_usd),
            "fee_usd_open": fee_usd if event == "open" else 0.0,
            "fee_btc_open": fee_btc_per if event == "open" else 0.0,
        }
        if event == "close":
            leg["exit_price_btc"] = price_btc
            leg["exit_price_usd"] = notional
            leg["fee_btc_close"] = fee_btc_per
            leg["fee_usd_close"] = fee_usd

        comment = (
            "perp %s %.4f BTC @ %.2f (mid %.2f) %.4f→%.4f %s"
            % (action, qty, px, mid, prev_qty, self.qty, reason)
        )
        pos_id = self.pos_id
        trade = Trade(
            entry_time=dt,
            exit_time=dt,
            entry_spot=float(mid),
            exit_spot=float(mid),
            entry_price_usd=notional if event == "open" else 0.0,
            exit_price_usd=notional if event == "close" else 0.0,
            fees=fee_usd,
            pnl=0.0,
            triggered=False,
            exit_reason=reason if event == "close" else "",
            exit_hour=0,
            entry_date=dt.strftime("%Y-%m-%d") if hasattr(dt, "strftime") else "",
            side=event,
            metadata={
                "pos_id": pos_id,
                "legs": [leg],
                "comment": comment,
                "perp_hedge": True,
                "ddh": True,
                "skip_open_fill": event == "close",
                "partial_close": partial,
                "skip_trade_log": True,
                "balance_cash_usd": float(balance_cash_usd),
            },
        )
        if now_flat:
            self.pos_id = None
            self.vintage_side = None

        logger.debug(
            "[delta_hedge] %s action=%s vintage=%s qty=%.4f fee=%.4f "
            "bal_cash=%.4f reason=%s",
            event, action, leg_side, delta_qty, fee_usd, balance_cash_usd, reason,
        )
        return trade


# Back-compat alias used by early hedged_theta code / tests.
PerpBook = DynamicDeltaHedge
