# Repricing: illiquid / absurd book quotes

**Status:** shipped 2026-10-30 (executable path); NAV/max-DD → **mark** 2026-11-26  
**Code:** `backtester/core/strategy_base.py` → `price_legs` / `_reprice_legs`  
**NAV:** `backtester/core/engine.py` → `_open_unrealized_pnl` (`mode="mark"`)  
**Config:** `backtester/core/config.toml` → `[repricing]`  
**Knob:** `book_vs_mark_min_frac` (default `0.25`; `0.0` = legacy)

---

## Two pricing lanes (do not conflate)

| Lane | Price mode | Used for |
|------|------------|----------|
| **Reported NAV / Max DD** | **`mark`** | Engine open MTM → `nav_high`/`nav_low`/`nav_close` → combo `max_dd_pct`, Sharpe path, factsheet peak intraday DD |
| **Executable / flatten** | **`executable`** (bid long / ask short) | TP checks, close helpers via `_reprice_legs`, any `price_mode="executable"` exit |

Strategy files still choose their own exit `price_mode` (typical: mark SL, executable TP). That does **not** drive the headline Max DD number.

---

## Why the executable book-sanity knob exists

Executable exits call `price_legs(..., mode="executable")`:

| Leg side | Book used | Intent |
|----------|-----------|--------|
| Short (sell) | **ask** (buy-to-close) | Conservative close cost |
| Long (buy) | **bid** (sell-to-close) | Conservative proceeds |

When the book is empty, we already fell back to **mark ± slip**. The bug was
that a **non-zero but absurd** bid skipped that fallback.

That matters most for **defined-risk multi-leg** books (credit verticals,
winged shorts) on the **executable** path: the short can mark near full
intrinsic while the wing is marked near zero → flatten cost far beyond
width × qty.

**Before 2026-11-26** the same executable path also fed NAV / max DD, so junk
books showed up as false peak drawdowns. NAV is now mark-only; this knob still
protects executable TP / close realism.

Mark-mode SL (`price_mode="mark"`) was already unchanged by the 2026-10-30 patch.

---

## Guideline

1. **Reported risk (NAV / Max DD):** exchange **mark** — fair value, stable.
2. **Exits that must be tradeable:** never assume better liquidity than a
   *credible* book shows (prefer conservative: harder / more expensive to exit).
3. **Do not invent disasters** from junk quotes (stale micro-bids, etc.) on
   the executable path.
4. A missing **row** for any leg still returns `None` for the whole package
   (NAV carry-forward) — we never mark the short alone while dropping the wing.

---

## Before / after (real case — executable path)

**Source:** run 810 combo `32d58bb79da6`, trade Aug 17 → Sep 1 2026  
**Structure:** short `BTC-4SEP26-66000-C` / long `BTC-4SEP26-70000-C`, qty **1.6**  
**Width:** $4 000 × 1.6 = **$6 400** structural max loss (credit ~$694 → ~$5.7k net)  
**Snapshot:** `data/market/options_2026-08-25.parquet` @ **2026-08-25 09:15 UTC**  
**Spot:** ~79 822

| Leg | bid | ask | mark |
|-----|-----|-----|------|
| Short 66000C | — | **0** | 0.1746 |
| Long 70000C | **0.01** | — | **0.1253** |

Config used: `slip_pct_zero_price = 0.25`, `min_mark_usd = 15`.

### BEFORE (`book_vs_mark_min_frac` effectively ignored — only `bid == 0`)

| Leg | Rule fired | BTC used | USD (× spot × 1.6) |
|-----|------------|----------|---------------------|
| Short | `ask == 0` → mark × 1.25 | 0.21825 | **~$27 874** liability |
| Long | `bid == 0.01` → **trust bid** | 0.01 | **~$1 277** asset |
| **Net mark-to-close** | | | **~$26 597** debit |
| **Unrealized PnL** | | | **~−$25 945** |
| **DD vs ~$101.5k peak** (when NAV used executable) | | | **~−25.6%** |

Same bar **intrinsic / mark package** ≈ **−$5.6k to −$6k** (matches width).  
Bundle `nav_low` that day under old executable NAV: **~75.5k**.

Closed trade later flattened at **~−$6 135** (wing did its job on realized PnL).

### AFTER (`book_vs_mark_min_frac = 0.25`) — executable only

Wing: `bid / mark = 0.01 / 0.1253 ≈ 0.08` **&lt; 0.25** → treat bid as unusable  
→ bid fallback `mark × (1 − 0.25) = 0.093975`

| Leg | Rule fired | BTC used | USD (× spot × 1.6) |
|-----|------------|----------|---------------------|
| Short | unchanged (`ask == 0` → mark×1.25) | 0.21825 | **~$27 874** |
| Long | absurd bid → mark×0.75 | 0.093975 | **~$12 002** |
| **Net mark-to-close** | | | **~$15 872** |
| **Unrealized (order of magnitude)** | | | **~−$15k** (still conservative vs width because short ask slip remains) |

### NAV / Max DD from 2026-11-26

Same bar under **mark** NAV: short mark + wing mark ≈ fair package (~width scale),
not the executable slip disaster. Reported `max_dd_pct` no longer depends on
thin ask/bid for open MTM.

Notes:

- Executable MTM is **still not** clamped to width; short zero-ask still pays
  **+25% slip** on mark. That is intentional conservatism on the short side for
  **exit** realism.
- Fair mark-mark vertical that bar remains ~−$5.6k.

---

## Config knobs

| Key | Default | Role |
|-----|---------|------|
| `min_mark_usd` | `15` | Mark must be large enough for ±slip fallback |
| `slip_pct_zero_price` | `0.25` | ask←mark×(1+s), bid←mark×(1−s) |
| `book_vs_mark_min_frac` | `0.25` | bid &lt; mark×frac ⇒ unusable; `0` = legacy |

---

## Blast radius

| Path | Effect of book-sanity / mark-NAV |
|------|----------------------------------|
| `mode="mark"` (typical SL) | Unchanged |
| **NAV / max DD** | **Mark** (2026-11-26) — fair value; not book-sanity |
| Executable TP / `_reprice_legs` | Book-sanity still applies |
| Old bundles | Unchanged on disk; **re-runs** can differ on Max DD |

Research tip: compare locked Starnberg (or similar winged) cells to pre-2026-11-26
artefacts only after noting NAV is now mark-based.

---

## Tests

```bash
python -m pytest tests/test_price_legs_book_sanity.py tests/test_engine_nav_mark_dd.py -q
```

- `tests/test_price_legs_book_sanity.py` — Aug-25-shaped quotes + frac=0 legacy (executable).
- `tests/test_engine_nav_mark_dd.py` — engine NAV / max DD uses mark; executable cache cannot poison DD.
