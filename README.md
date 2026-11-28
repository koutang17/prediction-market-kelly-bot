# Prediction Market Kelly Bot (15m BTC/ETH)

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](#quickstart--reproducibility)
[![Zero Core Dependencies](https://img.shields.io/badge/core%20deps-stdlib%20only-brightgreen.svg)](#repository-structure)
[![Unit Tests](https://img.shields.io/badge/tests-24%20passing-brightgreen.svg)](#quickstart--reproducibility)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey.svg)](LICENSE)

A production-hardened, **7×24 automated trading, microstructure auditing, and risk-control system** for 15-minute binary prediction markets (BTC/ETH Up-or-Down contracts via `@binance/agentic-wallet` CLI).

Built with Python 3.13 (standard library core), an honest leak-free Walk-Forward backtesting engine, fee-aware dynamic pre-trade gating, and a self-hosted web monitoring console.

> **AI-Assisted Engineering Workflow**: This project was built end-to-end using an AI-assisted coding (vibe coding) workflow—where the author owned strategy formulation, live microstructure diagnosis, risk specifications, backtest bias auditing, and unit-test acceptance.

> **Sanitized Open-Source Release**: All private keys, wallet credentials, proxy configs, webhook URLs, personal paths, and live account ledgers have been stripped. The repository ships with anonymized configuration templates, conditional probability tables, sample orderbook telemetry (`sample_orderbook_audit.jsonl`), and 24 offline unit tests.

---

## System Architecture

```mermaid
flowchart LR
    A[Binance K-Lines<br/>15m BTC / ETH] --> B[Signal Engine<br/>MIN_STREAK=2 + EMA24 Counter-Trend]
    B --> C[Conditional p-Table<br/>14d/90d Blend, MIN_N14=20]
    C --> D[Live Orderbook Quote<br/>Real-time Ask]
    D --> E{Fee-Aware Dynamic Gate<br/>edge = p - c_eff >= 0.006}
    E -- Skip --> F[orderbook_audit.jsonl<br/>Microstructure Telemetry]
    E -- Pass --> G[Fail-Closed Order Lock<br/>+ Risk Guards 8% Daily / 25% HWM]
    G --> H[Agentic Wallet CLI<br/>Single-Leg Execution & Auto-Redeem]
    H --> I[Atomic JSON State & CSV<br/>Zero-Drift Startup Reconcile]
    I --> J[Web Dashboard :8600<br/>Fail-Closed RBAC + Cloudflare Tunnel]
```

---

## Mathematical Model: External-Fee Kelly Sizing

Binary prediction contracts pay `1.000 USDT` per winning share and `0` on loss. Live execution receipts confirm **external taker fees** (`r = 0.02`, actual debit `stake × 1.02`, Maker `r = 0.0`, zero settlement fee). Ignoring external fees turns marginal positive-looking bets into structural negative-EV drag.

- **Effective unit cost**:
  $$c_{\text{eff}} = \text{price} \times (1 + r)$$
- **Net expected edge (dynamic pre-trade gate)**:
  $$\text{edge} = p - c_{\text{eff}} \ge 0.006$$
- **Fractional Kelly stake ratio** (mapped to nominal `--amount`):
  $$f_{\text{stake}} = \max\!\left(0,\; \frac{p - c_{\text{eff}}}{(1 + r)(1 - c_{\text{eff}})}\right) \times \text{pick\_frac}(L, \text{side})$$

---

## Empirical Benchmarks & Microstructure Findings

Full technical write-up: **[docs/MICROSTRUCTURE_POSTMORTEM.md](docs/MICROSTRUCTURE_POSTMORTEM.md)**

### 1. 365-Day Leak-Free Walk-Forward Backtest
*Window: 2025-11-27 to 2026-11-27 · 95-day warm-up · 0.516 avg entry + 2% external taker fee · EMA24 counter-trend · `MIN_STREAK = 2` · `ALPHA = 0` · zero lookahead bias*

| Market | Model | Total Bets | Win Rate | Cumulative PnL | ROI / Bet | Max Drawdown |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **BTC 15m** | `G3c_blend` | 7,863 | 54.8% | +4,826 U | **+3.39%** | 27.0% |
| **ETH 15m** | `G3c_blend_eth` | 8,086 | 56.1% | +9,871 U | **+6.66%** | 35.6% |

### 2. Controlled Adverse Selection Experiment (42 Windows)
Early live runs used two-leg split limit orders (`0.54` / `0.48`), causing severe adverse selection: winning windows filled only the upper half-position, while losing windows swept through both legs at full size.

| Execution Mode | 42-Window Paper ROI | Structural Behavior |
| :--- | ---: | :--- |
| **Single-Leg (Active)** | **+9.3%** | Symmetric fill profile; `split_enabled = false` permanently |
| **Two-Leg Split (Deprecated)** | **−14.7%** | Asymmetric fill bias on losing reversals |

### 3. 24-Hour Production Live Validation (2026-11-27 → 2026-11-28)
*Post-hardening 24h silent live observation across dual single-leg accounts (ETH & BTC 15m).*

| Metric | Engine A (ETH 15m) | Engine B (BTC 15m) | Verification Status |
| :--- | :---: | :---: | :--- |
| **Settled Bets / Win Rate** | 24 bets (58.3%) | 30 bets (60.0%) | Initial positive variance (`N=54`) |
| **Realized ROI / Bet** | +13.51% | +16.65% | Exceeds backtest baseline (small-sample caveat) |
| **Maker Unfilled Expiry Rate** | 4.0% (1/25) | 3.2% (1/31) | Low expiry drag on `0.51` limit quotes |
| **Realized Taker / Maker Fee** | 2.07% / 0.04% | 2.04% / 0.08% | Matches 2.0% / 0.0% fee model |
| **Wallet Reconciliation Drift** | `0.000000` | `0.000000` | Zero accounting drift |
| **Uptime & Stability** | 0 restarts / 0 tracebacks | 0 restarts / 0 tracebacks | 24h uninterrupted + 09:10 daily table sync |

> *Statistical Note*: A 24-hour window (`N = 54` settled bets) validates production stability, fee-model accuracy, low Maker expiry, and zero-drift accounting, but carries ~±9–10% binomial standard error on win rate. Live validation is continuing toward 100+ settled bets before further parameter changes.

---

## Production Risk & Engineering Safeguards

- **Fail-Closed Security**: Dashboard `_auth_role()` rejects all requests if `DASH_PASS` is unset; rate limiting parses `CF-Connecting-IP` behind Cloudflare Tunnel; `master` / `viewer` role separation.
- **Accounting Integrity**: Atomic JSON writes (`atomic_write_json`) with incremental `/api/config` merges; fixed post-redemption `claimable` cache race that previously double-counted bankroll; startup reconciliation verified at **`0.000000` balance drift** across dual accounts.
- **Hard Risk Stops**: 8% daily hard loss limit + 25% **rise-only high-water-mark** drawdown stop (removed legacy peak-lowering logic in `startup_reconcile()`).
- **Orderbook Telemetry**: Every signal window writes structured ask depth, effective cost, edge, mode (`maker`/`taker`), and action (`place`/`shadow_pass`/`skip`) to `orderbook_audit.jsonl`.

---

## Repository Structure

| File | Description |
| :--- | :--- |
| `predict_live_bot_kelly.py` | Main 7×24 execution engine: signal detection, fee-aware Kelly gating, order placement, settlement, and risk guards |
| `lifecycle.py` | Pure functions for pending-settlement lifecycle, cross-asset reconciliation, and Kelly math |
| `dashboard_server.py` / `dashboard.html` | Self-hosted monitoring & config console (RBAC, real-IP rate limit, atomic incremental config writes) |
| `backtest_kelly_15m_honest.py` | Leak-free 365-day Walk-Forward backtesting framework (`G1–G4` / `G3c`) |
| `update_kelly_p.py` / `update_kelly_daily.py` | Counter-trend conditional probability table generator & dual-asset daily validator |
| `trade_recorder.py` / `notify.py` | Structured CSV trade/cycle recorder and sanitized WeCom webhook stub |
| `tests_*.py` | 24 offline unit tests covering dynamic gating, config merging, dashboard levels, peak HWM, and bankroll races |
| `kelly_p_table_{BTC,ETH}_15m.json` | Conditional probability tables (14d/90d blend, `MIN_N14=20`) |
| `account_config.example.json` | Sanitized configuration template (placeholder bankroll `100.0`) |
| `sample_orderbook_audit.jsonl` | Anonymized live orderbook audit records |
| `docs/MICROSTRUCTURE_POSTMORTEM.md` | Engineering & quantitative post-mortem of live microstructure lessons |

---

## Quickstart & Reproducibility

### Run All 24 Offline Unit Tests (No Network / No Live Orders)
```bash
BOT_BASE_DIR=. python3 -m unittest \
  tests_phase2 \
  tests_config_merge \
  tests_dashboard_levels \
  tests_fix3
```

### Run Local Monitoring Dashboard (Demo Mode)
```bash
export BOT_BASE_DIR=.
export DASH_PASS="change_me_local_only"
python3 dashboard_server.py
```

### Environment Variables
See [`.env.example`](.env.example) for all optional runtime variables (`BOT_BASE_DIR`, `BAW_JS`, `BAW_JS_B`, `BAW_HOME_B`, `NODE_EXE`, `PROXY_BOOTSTRAP`, `WECOM_URL`, `DASH_PASS`).

---

## Roadmap (Phase 3)

- [ ] Migrate JSON/CSV state persistence to `sqlite3` with database-level order idempotency
- [ ] Replace REST polling with Binance WebSocket market streams to reduce boundary latency
- [ ] Remove local CLI wrapper patches in favor of native multi-profile wallet isolation

## Disclaimer

This repository is published strictly for quantitative research and systems engineering demonstration. It is not financial advice. Binary prediction markets carry high capital risk, and historical backtests do not guarantee future performance.
