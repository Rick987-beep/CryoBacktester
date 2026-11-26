---
name: marketing
description: >-
  Build and ship investor strategy reports and due-diligence packs from locked
  backtest combos. Use when generating monthly marketing artefacts, refreshing
  ship PDFs/CSVs, adding a promoted product, or zipping allocator-facing files
  under workspace/marketing/ship/.
---

# Strategy marketing — ship reports & diligence

## When to use

- Monthly (or ad-hoc) refresh of **investor-facing** strategy PDFs and diligence CSVs
- Adding a **new promoted product** after research funnel closes
- Locating the **canonical ship path** for a product (never guess from old `analysis/` trees)

## Layout (canonical)

```
workspace/marketing/
  ship/{product_id}/          DISTRIBUTABLE — zip for allocators
  _build/{product_id}/        scripts, data/, _internal/, quality.json
  tools/                      export_diligence, build_investor_report, naming, investor_notes, social_square
  catalog.json                internal inventory (run/combo/rebuild commands)
  archive/                    superseded ship vintages
```

**Rule:** only `ship/` is investor-safe. Never put scripts, run ids, combo hashes, or rebuild CSVs in `ship/`.

## Filenames (locked convention)

| Artefact | Pattern |
|----------|---------|
| Strategy report | `{product_id}_strategyreport_{MMYYYY}.pdf` |
| NAV daily | `{product_id}_nav_daily_{MMYYYY}.csv` |
| NAV extended | `{product_id}_nav_daily_extended_{MMYYYY}.csv` |
| Trades | `{product_id}_trades_{MMYYYY}.csv` / `.json` / `.pdf` |
| Social square | `{product_id}_social_{MMYYYY}.png` (1080×1080 LinkedIn / X) |

`MMYYYY` = report vintage (usually backtest window **end month**), e.g. `082026`.  
Helpers: `workspace/marketing/tools/naming.py`. Paths in `catalog.json`.

## Promoted products (current)

Read [`workspace/marketing/catalog.json`](../../workspace/marketing/catalog.json) — do not hard-code run/combo in ship copy.

| Product id | Display name | Status |
|------------|--------------|--------|
| `starnberg` | Starnberg | promoted |
| `monopteros` | Monopteros | **withdrawn** (Oct-2026 dump / left-tail risk — run `819` / `7e21b64f1d94`) |
| `lenbach` | Lenbach | **withdrawn** (Aug-2026 blow-up; overhaul pending — run `759` / `fc678e1a6b1e`) |

## Monthly refresh workflow

1. **Check lock** — `catalog.json` run/combo still current? If the funnel moved, use **run-lookup** first.
2. **Refresh rebuild inputs** (only if lock or window changed):
   ```bash
   python -m backtester.inspect combo RUN HASH --full   # params
   python -m backtester.inspect trades RUN HASH --out workspace/marketing/_build/{id}/data/trades.csv
   # NAV: export combo equity_daily to _build/{id}/data/equity_daily.csv (nav_close column required)
   ```
3. **Rebuild strategy report** (Cryo/Aureas pack via agent-commons; emits `_build/brand/`):
   ```bash
   # agent-commons required — auto-detected from ~/agent-commons, or:
   export PYTHONPATH="$HOME/agent-commons${PYTHONPATH:+:$PYTHONPATH}"
   # optional discovery: ~/agent-commons/.venv/bin/ac-brand paths
   python workspace/marketing/_build/{id}/render.py      # starnberg
   python workspace/marketing/_build/{id}/build_report.py  # monopteros
   ```
   Ship PDFs use pack CSS plus static matplotlib charts (no Chart.js). Use the
   **strategy-report** + **brand** skills; never invent hex outside the pack.
4. **Export diligence + social square** (pandas + headless Chrome for PNG):
   ```bash
   python workspace/marketing/export_diligence.py              # all promoted
   python workspace/marketing/export_diligence.py monopteros # one product
   # social-only: python workspace/marketing/tools/social_square.py
   ```
5. **New vintage?** Move prior `ship/{id}/*_{OLDMMYYYY}.*` → `archive/{id}/{YYYY-MM-DD}_{reason}/`. Update `catalog.json` (`report_period`, diligence paths, `report_pdf`).
6. **Verify** — `python -m pytest workspace/tests/test_marketing.py -v`

## Adding a new promoted product

1. Close research (run-audit / WFO as needed); lock run + combo in **run-lookup**.
2. Create `_build/{product_id}/`:
   - `data/equity_daily.csv`, `data/trades.csv`
   - `_internal/` for params/combo_stats (optional; do not distribute)
   - `build_report.py` or `render.py` with `StrategyReportCopy` + `build_investor_report()`
3. Set `REPORT_PERIOD` and product copy in the build script; wire `ship_report_path(_MARKETING, product_id, period)`.
4. Add entry to `catalog.json` (`products[]` with `report_pdf`, `diligence`, `rebuild` commands).
5. Run build + `export_diligence.py {product_id}` (writes diligence + social PNG).
6. Confirm `ship/{product_id}/` has the PDF pack and passes investor tests.

## Brand (Cryo/Aureas)

Investor ship artefacts are **rebuilt from pack-faithful templates** under
`workspace/marketing/tools/templates/` (not a token alias of the old shell):

| Artefact | Template | Pack mapping |
|----------|----------|--------------|
| Strategy report | `strategy_report.html.j2` + `strategy_report_layout.css` | `ca-document`, plain `ca-report-header` (no hatch), `ca-eyebrow`, type roles (`ca-type-*`), `ca-section-label`, `ca-rule-*`, `ca-numbers`, `ca-bullets`, `ca-callout`; KPI/highlight figures use **document** stack (not `font.data`) |
| Trade-log HTML | `trades.html.j2` | Same header / type / table language |
| Social square PNG | `social_square.html.j2` | Plain navy header, `ca-eyebrow` / `ca-type-display` / `ca-section-label`; KPI figures document stack @ 52px; equity/DD axes bound to plotted series |

CSS bundle (reports/trades): emitted `document.css` + `strategy_report.css` bridge + layout.  
Social square: pack tokens inlined in the template (no hatch).  
Skills: **marketing** · **strategy-report** · **brand**. Visual law: `DESIGN_DECISION.md`.

## Social square

Locked 1080×1080 eye-catcher (`tools/social_square.py` → `templates/social_square.html.j2`):
plain navy header, daily equity + drawdown (Chart.js; Y-axes from series, not
nice-tick inflation), three KPIs, Aureas GmbH footer. Pitch scraped from the
ship report `header-subtitle`. Preview: `_build/social_square_preview.html`.
Requires Google Chrome / Chromium for PNG.

## Investor copy rules

- Build scripts set `performance_lead_html` and `notes_html` via `tools/investor_notes.py` — **no post-hoc sanitization**.
- Ship PDF/JSON must not contain: run ids, combo hashes, strategy module names, "engine lock", "replayed", "chain replay".
- Internal metadata stays in `catalog.json` and `_build/_internal/` only.

## Do not use

- `workspace/archive/analysis/starnberg_strategy_report*` — historical v1–v3 iterations; not canonical ship paths.
- `workspace/archive/analysis/marketing/` — redirect stub only.
- Old per-product folders at `workspace/marketing/{id}/` (removed; use `ship/` + `_build/`).

## Distribute

Zip `workspace/marketing/ship/{product_id}/` (7 files) or entire `ship/` for all products.
