# CryoBacktester — Agent Context / Working Memory

**Version:** 1.0.0 | **Created:** May 2026

Primary orientation guide for AI agents working on CryoBacktester.
Read fully before touching any code.

**This repo contains backtesting code only. There is no live trading, no exchange credentials, no production server.**

---

## ⚠️ Hard Rules for AI Agents

1. **Never `git push`** without explicit user approval. **Stay on `main`.** Fallback-commit before touching code (skip if the tree is already clean). Do not start a topic branch, extra worktree, or `wip/<topic>` unless the user asks or a spec requires isolation. **Do commit** after each named research step (new strategy version, experiment A/B/C run, a selector/grid closed) once tests pass — do not wait for “please commit”. Never commit secrets, `data/runs/`, or one-off analysis blobs. See `.cursor/rules/step-commits.mdc`.
2. **For any task bigger than a small edit: present a plan first.** Wait for the user to say "CODE" before writing code.
3. **Bug spotted? Describe it, do NOT fix it.** Report the problem and stop. Wait for "CODE".
4. **Run tests before and after any code change:** `python -m pytest tests/ -v` (plus `workspace/tests/` when the private submodule is checked out). See `docs/workspace-submodule.md`.
5. **`PARAM_GRID` and `DATE_RANGE` in strategy files are NOT sacred.** Change them freely as part of any analysis or reproduction task — they are working state, not protected config.

---

## What this repo is

BTC options backtester using real Deribit historical tick data. Replays 5-minute option chain snapshots, evaluates parameter grids across strategies in a single data pass, and generates self-contained HTML reports with equity curves, heatmaps, composite scoring, and trade logs.

The companion live trading repo is **CryoTrader** (`https://github.com/Rick987-beep/CryoTrader`).
Strategies are occasionally ported from CryoBacktester → CryoTrader — that is the only coupling.

---

## Repo structure

Three planes: **product** (`backtester/`), **private workspace submodule** (`workspace/`), **data** (`data/`).

```
CryoBacktester/
├── backtester/          # PRODUCT — engine, UI, indicators, research code, jobd
│   ├── catalog.py       # private workspace submodule or blueprint-only fallback
│   ├── strategies/      # blueprint_howto.py only (public demo)
│   ├── research/        # run_audit, experiment loader, WFO (code — not TOMLs)
│   └── run.py           # CLI; STRATEGIES façade from backtester.catalog
├── workspace/           # PRIVATE submodule — USER WORK
│   ├── catalog.py       # full strategy registry (maintainer)
│   ├── strategies/      # tudysho, theta_engine, long_signal, …
│   ├── experiments/     # sole TOML experiment home
│   ├── marketing/       # ship / _build / archive
│   ├── analysis/        # ACTIVE research I/O (run_audit, livecompare)
│   ├── archive/         # CLOSED research (archive-without-delete)
│   ├── handover/        # CryoTrader port packs
│   └── tests/
├── data/                # DATA — engine artefacts (runs, jobs, market, …)
```

**Planes:** interpretation of runs → `workspace/analysis/`; raw run bundles + jobd → `data/runs/`, `data/jobs/`. Closed research → `workspace/archive/` (never delete unique blobs).

Path overrides: `CRYOBT_MARKET_DATA`, `CRYOBT_KLINE_DIR` / `CRYOTRADER_KLINE_DIR`, `CRYOBT_RUNS`, `CRYOBT_JOBS` (see `backtester.core.paths`).

## CLI

```bash
# Discovery — wide parameter grid, full date range
python -m backtester.run --strategy <name>

# Inner combo-shard workers (auto from P-cores + RAM; 1 = single-process)
python -m backtester.run --strategy <name> --workers 4
# or: CRYOBT_GRID_WORKERS=4 python -m backtester.run --strategy <name>

# Detached enqueue (jobd). Foreground is still the default.
# Jobs isolate UI state (CRYOBT_UI_STATE) and write bundles under data/jobs/<id>/out/.
python -m backtester.run --strategy <name> --detach
python -m backtester.job snapshot
python -m backtester.job ping
python -m backtester.job status JOB_ID
python -m backtester.job cancel JOB_ID

# With robustness stats (Deflated Sharpe Ratio)
python -m backtester.run --strategy short_str_turb_dyn --robustness

# Sensitivity analysis around a known-good candidate
python -m backtester.run --experiment short_str_turb_dyn_v1 --mode sensitivity

# Walk-forward validation
python -m backtester.run --experiment short_str_turb_dyn_v1 --mode wfo

# Research UI — native window (preferred)
python -m backtester.ui.desktop
# New Run enqueues on jobd; progress / queue / log on Backtester Run.
# Closing the window does not stop the backtest.
# or: open scripts/macos/CryoBacktester.app

# Research UI — browser / Terminal (dev)
python -m backtester.ui.app --no-browser

# Look up a past run / combo (fast path — do not load full grids)
python -m backtester.inspect show 748
python -m backtester.inspect combo 748 f8a7e1d9ecec

# Grid quality audit (influence / danger / curve-fit / live picks)
python -m backtester.research.run_audit 748 --html
# alias: python -m backtester.inspect audit 748 --html
```

Strategy IDs: see `workspace/catalog.py` (tudysho*, theta_engine_v*, blueprint_howto, …)

All other strategies are in `backtester/archive/strategies_to_be_fixed/` — not in the CLI registry.

---

## Agent skills (Cursor)

Project skills live under `.cursor/skills/`. Read the matching `SKILL.md` before
improvising lookup, grid autopsy, or live-vs-BT work.

| Skill | When | Entry |
|-------|------|-------|
| **run-lookup** | Run id / bundle / combo hash / trades / fills / metrics | `python -m backtester.inspect …` |
| **run-audit** | Analyse an existing grid: what drives results, danger, overfitting, diverse live picks | `python -m backtester.research.run_audit RUN [--html]` |
| **livecompare** | CryoTrader live slot vs backtest parity | `python -m backtester.compare run --slot …` |
| **marketing** | Ship strategy reports + diligence CSVs for promoted products (Cryo/Aureas pack templates) | `workspace/marketing/` — see skill |

Outputs: run-audit → `workspace/analysis/run_audit/<bundle_stem>/`; livecompare → `workspace/analysis/livecompare/`; marketing ship → `workspace/marketing/ship/`. Do not commit one-off analysis blobs.

---

## Runtime model

1. Load snapshot parquets from `data/market/` via `MarketReplay`
2. `engine.run_grid_full()` runs **all parameter combos in one pass** (optional inner combo-shard `--workers`)
3. `GridResult` computes vectorised metrics per combo: Sharpe, PnL, Omega, Ulcer Index, drawdown, DSR, composite score
4. `backtester.reporting.generate_html()` renders a self-contained HTML file (no recomputation)

Detached runs (`--detach` / UI New Run) wrap that kernel in jobd. Observe `data/jobs/`; do not killpg jobs when the UI quits.

---

## Research pipeline (three steps)

```
Step 1 — Discovery
  Wide PARAM_GRID (hundreds of combos), full date range.
  Inner workers: python -m backtester.run --strategy <name> --workers 4
  (auto from P-cores + RAM if omitted; 1 = single-process).
  Goal: find which region of parameter space is profitable at all.
  Then: python -m backtester.research.run_audit <run> --html
        (influence / danger / curve-fit / diverse live picks)

Step 2 — Sensitivity
  --experiment <name> --mode sensitivity
  Narrow grid around the Step 1 candidate.
  Goal: is the candidate on a smooth hill or a spike?

Step 3 — Walk-Forward Validation
  --experiment <name> --mode wfo
  IS uses wide PARAM_GRID; OOS is truly unseen.
  Goal: does the region stay profitable on future data?
```

**PARAM_GRID in each strategy file is the wide, unbiased discovery grid — never narrow it post-hoc.**
Experiment TOMLs in `workspace/experiments/` capture candidates separately.
Past-run lookup: `.cursor/skills/run-lookup/` · grid autopsy: `.cursor/skills/run-audit/`.

---

## Testing

```bash
# Product / engine tests (always do this)
python -m pytest tests/ -v

# Inner combo-shard workers
python -m pytest tests/test_engine_workers_*.py tests/test_grid_workers_resolve.py -v

# Detached jobs (fast stub queue tests + real job_smoke E2E)
python -m pytest tests/job -v

# GUI job client (enqueue / quit-does-not-kill / reconnect / brand shell / Configuration)
python -m pytest tests/ui/test_run_service.py tests/ui/test_desktop_shell.py tests/ui/test_run_service_lifecycle.py tests/ui/test_backtester_run_view.py tests/ui/test_brand_shell.py tests/ui/test_configuration_view.py -v

# Strategy tests (private workspace submodule)
python -m pytest workspace/tests/ -v

# Live/network tests only when explicitly asked
python -m pytest workspace/tests/ -m live -v
```

Product tests live in `tests/`. Strategy tests live in `workspace/tests/`. `@pytest.mark.live` tests require network access and are deselected by default (`addopts = "-m 'not live'"`).

---

## Data

Parquet snapshots live in `data/market/` (~924 MB, gitignored). Two ingestion sources:

**Tardis bulk download** (historic, up to ~2 weeks lag):
```bash
python -m backtester.ingest.tardis.bulk_fetch
```

**Sync live recorder data from VPS** (`ct-recorder` on the production box):
```bash
python -m backtester.ingest.sync_vps --days 14          # dry run
python -m backtester.ingest.sync_vps --all --confirm    # transfer + local QA
python -m backtester.ingest.sync_vps --all --confirm --no-qa
```
Pulls `options_*.parquet` / `spot_track_*.parquet` into `backtester/data`
(→ `data/market/`). After `--confirm`, logs per-day completeness / size warnings
(options snaps vs 288, gaps, thin instruments; spot bars, head truncation, gaps).
Config: `RECORDER_VPS_*` / `RECORDER_SSH_KEY` in `.env` (see `.env.example`).

Hetzner Cloud lookup/inspect/create/delete is the global Cursor skill `hetzner` (`ac-hetzner`, `api.hetzner.cloud`). Read-only SSH inspect is allowed; recorder ingest stays `sync_vps`. Never delete TradeUbuHetz (`46.225.137.92`). Apps `91.107.208.208`, Storage Box `u626177`.

### ⚠️ Cloud Agent data availability (TODO — unresolved)

The full historic dataset currently lives **only on the maintainer's local
machine**. It is **not** on the VPS, and there is **no active Tardis account**,
so neither ingestion path above works from a fresh Cloud Agent right now.

Consequence: Cloud Agents boot with **no** `data/market/` parquets. The engine,
UI, CLI, and the whole test suite work, but a real full-history backtest cannot
run until the data is supplied (synthetic data can drive smoke tests only).

To fix later, pick one: reactivate a Tardis account (`TARDIS_API_KEY` secret +
`bulk_fetch`), restore the VPS recorder + sync (SSH-key secret + egress
allowlist), or upload the parquets to storage the VM can reach and pull them in
`.cursor/install.sh`. Environment setup (`.cursor/environment.json`) is otherwise
complete; only the data plane is outstanding.

---

## Indicators (`backtester/indicators/`)

Pure-compute functions used by backtester strategies via `backtester.indicators.pipeline`:

| File | Purpose |
|------|---------|
| `pipeline.py` | `IndicatorDep` / `build_indicators` — wires compute into the engine |
| `hist_data.py` | Persistent on-disk Binance kline cache — loads/saves to disk, no live fetch at backtest time |
| `supertrend.py` | SuperTrend computation |
| `turbulence.py` | Composite turbulence score (Parkinson RV, trend, burst, decay) |
| `trend_regime.py` | 3-state BTC trend composite (+1 / 0 / −1) |
| `ingest_klines.py` | CLI to refresh the on-disk kline cache |

**Design rule**: backtesting must be fully reproducible from cached/historic data.
Never add live-API fetches inside the backtest loop — only `hist_data.py`-style on-disk caches.
These indicator files are separate copies from CryoTrader's `indicators/` — they diverge independently.

---

## Coding conventions

- Python 3.12; venv at `.venv/`
- Strategies implement the `Strategy` protocol from `backtester/core/strategy_base.py`
- **Canonical strategy code** lives under `workspace/strategies/{family}/` (tudysho, theta_engine, other)
- Register new strategies in `workspace/catalog.py` (stable ID + family + status) — never rename IDs
- `backtester/strategies/` holds **public `blueprint_howto` only** — private strategies live under `workspace/strategies/`; do not add workspace re-export shims
- `PARAM_GRID` in each strategy = wide, unbiased discovery grid (never narrowed post-hoc)
- Experiment TOMLs in `workspace/experiments/` only (no `backtester/experiments/`)
- Active analysis I/O: `workspace/analysis/`; closed research: `workspace/archive/`
- Market data / runs / jobs / kline cache: `data/` (see `backtester.core.paths` + env overrides)
- `logging.getLogger(__name__)` in every module

---

## Writing a new strategy — quick reference

The canonical pattern lives in `workspace/strategies/other/blueprint_howto.py` — read it first.
Full detail is in `docs/strategy_howto.md`.
Put new strategies under the right family dir and register them in `workspace/catalog.py`.

### Required imports
```python
from backtester.core.option_selection import select_by_delta
from backtester.core.expiry_utils import expiry_dt_utc, select_expiry
from backtester.core.pricing import deribit_fee_per_leg, EXPIRY_HOUR_UTC
from backtester.core.strategy_base import (
 OpenPosition, Trade, check_expiry, close_position,
 price_legs, profit_target_pct, stop_loss_pct, max_hold_hours,
)
```

### configure() — wire up exit conditions
```python
def configure(self, params):
 self._sl_pct  = float(params["stop_loss_pct"])
 self._tp_pct  = float(params.get("take_profit_pct", 0.0))
 self._pos     = None
 self._opened  = False
 # SL uses mark (stable, not manipulable by wide spreads)
 # TP uses executable (bid/ask — only fires when real market price available)
 self._exit_conds = [stop_loss_pct(self._sl_pct, price_mode="mark")]
 if self._tp_pct > 0:
  self._exit_conds.append(profit_target_pct(self._tp_pct, price_mode="executable"))
```

### Required leg fields (at open)
```python
leg = {
 "strike":          float,   # USD
 "is_call":         bool,
 "expiry":          str,     # e.g. "28MAY26"
 "side":            "sell",  # or "buy" — drives price_legs() per-leg pricing
 "qty":             float,
 "price_btc":       float,   # fill price (bid for short, ask for long)
 "entry_price":     float,   # same as price_btc (alias)
 "entry_price_usd": float,   # price_btc × spot × qty
 "entry_spot":      float,   # spot at entry (for close_position PnL math)
 "entry_bid":       float,   # for logs / reporting
 "entry_ask":       float,
 "entry_mark":      float,
 "entry_iv":        float,   # mark_iv from parquet (already %, e.g. 34.4 = 34.4%)
 "entry_delta":     float,
 "fee_usd_open":    float,   # deribit_fee_per_leg(spot, entry_price_usd)
}
```

### Required leg fields (added at close, before calling close_position)
```python
leg["exit_price_btc"] = float   # fill price at close
leg["exit_price_usd"] = float   # exit_price_btc × exit_spot × qty
```

### pos.metadata — mandatory keys
```python
metadata = {
 "direction": "sell",   # or "buy" — drives stop_loss_pct/profit_target_pct
 "expiry":    expiry,   # expiry code string
 "expiry_dt": exp_dt,   # tz-aware datetime — used by check_expiry()
 "pos_id":    pos_id,   # monotonic int — links open fills to close fills
}
```

### IV note
`mark_iv` in parquet is stored as a **percentage** (e.g. `34.4` = 34.4%).
Do NOT multiply by 100. Do NOT divide by 100 when storing in leg dict.

### price_legs modes
- `"mark"` — exchange model price; stable; use for SL. Engine NAV / reported `max_dd_pct` always marks open books with mark (independent of strategy exit mode).
- `"executable"` — ask for sell legs, bid for buy legs; use for TP / flatten realism (not headline Max DD)
- `"bid"` / `"ask"` — always that side regardless of leg direction

### Register in catalog (not run.py)
```python
# workspace/catalog.py — add a StrategySpec in _build_specs():
from workspace.strategies.other.my_strategy import MyStrategy
...
StrategySpec("my_strategy", "other", MyStrategy, status="active"),
```
Optional: add a thin shim at `backtester/strategies/my_strategy.py` that re-exports the class
so old `from backtester.strategies.my_strategy import …` imports keep working.

`backtester.run.STRATEGIES` is built automatically from the catalog.

---

## Research learnings (not locks)

These are results, not bans. New experiments are always allowed — including
revisiting the same region with a different idea.

**TuDySho 98% WR cells** sell very low delta, 1DTE, late NYC, often with
`min_otm` — they do not size (6 contracts per 1 BTC equity nightly).

**`tudysho_v4`** (bundle `tudysho_v4_20260819_123515`, 2025-04-11 → 2026-08-18):
honest 1DTE strangle at delta 0.15–0.25, morning–noon entry, 2–3× mark SL +
% proximity. Loss-rate floor worked (every cell ≥17% losers) but the book did
not pay: 11/324 profitable, median −$25k / −31% DD on $100k, median PF 0.79.
Best cell +16% / −13% DD sat at 0.15 / 12:00 NYC / turbulence 100. Stops
(~23% of trades) cost ~3× a typical win; open fees hit the Deribit 10.42%
cap of credit. Earlier entry was worse. This *grid* is closed; the version
is frozen as the artefact. Related ideas (defined-risk, longer DTE, other
tenors) are still open.

**`theta_engine_v14` `dte123`** (run 730, 2025-08-17 → 2026-08-18):
equal-weight 25Δ RR on exact 1/2/3 DTE never beat `front` (1 DTE) or
`skew6` (~14d) on the four baseline books. Front or skew6 is enough;
`dte123` stays in code as a closed selector.

**v14 #1 book:** RichForce2 15 skew6 (`eff2523b17b8`, run 727). Fan-out
only: Daily16, RichForce2 16 front, RichDay15.

**`theta_engine_v16`:** Mode C shorts + premium-match paired wing
(`wing_price_div` / `wing_budget_pct`).

**`theta_engine_v17`:** v14 plus investor D/G sidecar, locked to RichForce2
16 front (`c8573c839903`). Meter first; overlays later. (`theta_engine_v15`
was never a shipped ID — do not reuse.)

**`theta_engine_v17` rich qty sizing** (run 741,
`theta_engine_v17_20260822_090110`, 2025-08-17 → 2026-08-18): size-down when
expensive via `front_vrp` × `iv_rank_60` (`rich_mode=on`, 108 cells vs naked
baseline). Goal was better PnL / DD / Sharpe — not Greek compliance. Every
`on` cell lost on PnL, Sharpe, and Calmar; WR and trade count unchanged;
cuts hit winners harder than losers. Mild DD / breach relief only. **Grid
closed**; default stays `rich_mode=none`. Logic + `V17_RICH_DISCOVERY_GRID`
kept in `v17.py` as the artefact.

**`theta_engine_v18` / Starnberg:** marketing name **Starnberg**.
RichForce2 16 front + stops + 1:1 wing. Run 742 closed credit SL /
tight stops. Working stop baselines: **Late1Eq5** (`d550e3296f17`) and
**Full2Eq8** (`731b1d03b15d`). Favourite (run 746): `a1d621a81904` —
Full2Eq8 × `wing_pct=0.07` × `min_width_usd=2500` (always hedged).
`wing_pct` (0 = naked) adds equal-qty further-OTM long, same expiry,
width = pct × short strike; `min_width_usd` floors listed width (0 = off).
No `max_width_usd`. Design-A stop grid kept as `V18_STOP_DISCOVERY_GRID`.
Wings = investor principle (never naked), not a PnL/greek silver bullet.

**`theta_engine_v19` Lenbach rebuild (paused after Step 2):** fork of
`base` after Lenbach (run 759 / `fc678e1a6b1e`) Aug-2026 blow-up.
DATE_RANGE → 2026-08-31; fixed exits SL 2× / TP 0.60 through Step 2.
Step 1 run **775**: occupancy dominates; peak-DD pause inert; soft mc
8–10. Step 2 run **776** (`V19_STEP2_DISCOVERY_GRID`, 3000 cells):
`side_imbalance_limit` dominates — skew-only best full-sample / worst
Aug; limit 1 dangerous; soft force 2–4 helps Aug; prefer
`force_after_days=3`, gap 0–1; launch gate ≈ noise. Live picks (not
locks): `c823cd1f9665`, `bc7b45e82c5c`. **Next = Step 3 exits.** See
`.cursor/rules/theta-engine-baselines.mdc` and `v19.py` docstring.

**`theta_engine_v20` Starnberg discovery (open):** fork of v18. Rich-qty
sizing removed (v17 artefact only). Step-1 grid opens wing distance +
min/max listed width, unpacked credit/prox/equity stops, and
`force_after_days` (0 = no force). Artefact: `V20_STEP1_DISCOVERY_GRID`
(10800 cells). Marketing Starnberg stays on v18.

**`theta_engine_v21` soft RichDay discovery (closed — no VRP timing edge):**
soft side of v20 / run 817 — no force. Axes were `vrp_min` × `rv_window`
(7/15/30/45/60) × `entry_hour_nyc`. Artefact: `V21_STEP1_DISCOVERY_GRID`.
Run 821 (short window): RV30 dominates short windows. **Run 823** (v20,
`2025-04-11`→`2026-11-15`): daily VRP≥4 does **not** beat forced/poor days
on per-trade expectancy (rich≈forced avg PnL; force=2 ≫ force=0 on PnL and
Sharpe). VRP gate ≈ occupancy throttle. Prefer force≈2 or daily clock;
do not reopen DVOL−RV_N RichDay as alpha without a new predictor.

**`theta_engine_v22` schedule vs signal (closed — no IV/trend entry edge):**
winged soft lock; `entry_mode` schedule vs signal; axes `entry_hour_nyc`
× `cadence` × `iv_rich_min` × `trend_filter` (160-cell artefact). **Run
831** (`theta_engine_v22_20261118_134708`): hour dominates; trend ≈
inert; option-IV gate does not beat ungated schedule `force2@11`
(`30edb7d3b5a1`, S~2.11). Pre-split 826/828/829 discarded for this
question. Do not reopen without a new signal; Sharpe~3 goalpost `016e…`
is RichForce OR (gap1), not this idea.

**`theta_engine_v23` schedule + stops foundation (open):** fork of **v18**
(not v20/v22). NYC `wd_mon`…`wd_sun` allow flags × `entry_hour_nyc` ×
unpacked SL/prox/equity; always-hedged wing lock. No RichForce / VRP /
signal / cadence / weekend_cover / max_concurrent / hold / TP. Artefact:
`V23_STEP1_DISCOVERY_GRID` (20736 cells). Goalpost `016e0c14c50c`
(v20/823). Skip-day filters = Step 2.

**`theta_engine_v24` Starnberg play (open):** fork of **v18** (not v23).
RichForce OR kept (`vrp_min` × `force_after_days`) with NYC
`entry_hour_nyc` + weekday flags + unpacked Full2Eq8-style exits.
Defaults in `V24_STARNBERG_DEFAULTS` (wing 0.07 / minW 2500 / prox 2@16 /
eq 8 / vrp 4 / force 2 / Mon–Fri @ 11 NYC). Marketing Starnberg stays on
**v18** / `a1d621a81904`. Artefact: `V24_STEP1_DISCOVERY_GRID` (108 cells).

**`theta_engine_v20` long-window revisit (run 823):** 648 cells, 100%
profitable, half-split Spearman ~0.85. Drivers: **delta** then
**force_after_days** (2 best, 5 worst, 0=rich-only middle). Stops/wings
≈ noise / duplicate outcomes. Live-shaped packs stay force=2 × δ0.25.

**`ccrelaunch_v1_backspread` Step-1 (run 804, 2026-10-14; paused 2026-10-15):**
Coincall long-convexity backspread; packed grid 2880 cells. **Paused /
closed** — not a live book; catalog `frozen`. ~51% zero trades
(`coil_break` never fired under joint coil+ignite+break@15:00); ~74% exits
`stop_loss`; clock-side call/put/wing_cheap death-valley; 3.5% profitable;
0 live picks. Best island only: `ignite` + SL off (thin, not a lock).
Resume checklist (parked): loosen coil_break, demote clock sides, redesign
exits, AUM $500k in job. Plan §12:
`workspace/strategies/ccrelaunch/BACKSPREAD_PLAN.md`.

---

## Key documents

| File | Content |
|------|---------|
| `README.md` | Full backtester workflow, research pipeline, all sections |
| `CHANGELOG.md` | Checkpoint history of notable product changes |
| `.cursor/skills/run-lookup/SKILL.md` | Locate runs/combos via `backtester.inspect` |
| `.cursor/skills/marketing/SKILL.md` | Monthly ship reports + diligence; Cryo/Aureas brand templates |
| `.cursor/skills/run-audit/SKILL.md` | Grid quality autopsy (influence / danger / curve-fit / live picks) |
| `.cursor/skills/livecompare/SKILL.md` | Live CryoTrader vs backtest comparison |
| `workspace/analysis/run_audit/README.md` | Run-audit CLI outputs (active) |
| `workspace/analysis/livecompare/README.md` | Livecompare CLI outputs (active) |
| `workspace/archive/README.md` | Closed research archive guiderail |
| `scripts/macos/brand/DESIGN.md` | Cryo product-family visual language (icons / palette) |
| `backtester/ui/brand/` | Research UI light shell (cryo_aureas tokens + CSS) |
| `brand/` | Local specimen + signed-off mockups (`mockups/configuration.html`, …) |
| `docs/strategy_howto.md` | How to write a new strategy — authoritative reference |
| `workspace/strategies/other/blueprint_howto.py` | Canonical working strategy implementation |
| `workspace/catalog.py` | Family registry + stable strategy IDs |
| `workspace/strategies/ccrelaunch/` | Coincall relaunch (LIMITS, backspread plan, v1) |
| `workspace/README.md` / `data/README.md` | Use-plane and data-plane conventions |
| `backtester/core/config.toml` | Scoring weights, grid params, simulation config |
| `backtester/core/paths.py` | Data-plane path resolver + env overrides |
| `backtester/ingest/tardis/TARDIS_DATA_NOTES.md` | Tardis data format notes |
| `backtester/ingest/tardis/TARDIS_ARCHIVE_PLAN.md` | Raw options_chain archive to Storage Box (download-only, pre-expiry) |
| `backtester/ingest/tardis/BULK_DOWNLOAD_PLAN.md` | Bulk extract pipeline (gz → parquets) |
