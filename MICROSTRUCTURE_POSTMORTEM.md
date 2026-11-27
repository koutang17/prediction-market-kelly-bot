# Microstructure & Production Engineering Post-Mortem

This document records four real-world quantitative and engineering failure modes uncovered while operating a 7×24 automated trading system on 15-minute BTC/ETH binary prediction markets, along with the controlled experiments and code fixes used to resolve them.

---

## 1. Adverse Selection in Two-Leg Split Limit Orders

- **Symptom**: Early live deployment (353 bets on Account A) suffered a 47.0% win rate and triggered a drawdown circuit breaker despite positive historical streak probabilities.
- **Root Cause**: Splitting orders into two limit legs (`0.54` upper / `0.48` lower) created severe **asymmetric fill bias**:
  - When a reversal trade moved in our favor quickly, only the `0.54` upper leg filled (half position on winners).
  - When momentum continued against us, price swept straight through `0.54` and `0.48` (full position on losers).
- **Controlled Verification**: A 42-window paper-trading comparison isolated the effect directly:
  - Single-leg execution: **+9.3% ROI**
  - Two-leg split execution: **−14.7% ROI**
- **Fix**: Permanently disabled split orders (`split_enabled = false`) and switched to single-leg execution with post-quote dynamic gating.

---

## 2. Unmodeled External Taker Fees (2%) Creating Negative-EV Leakage

- **Symptom**: Legacy pre-trade gating checked `p - 0.51 >= 0.006`, ignoring both live ask slippage (realized mean `0.516`) and the **2% external taker fee** (`stake × 1.02` actual debit verified from wallet receipts).
- **Math Fix**:
  - Effective break-even probability for a taker fill at `0.516` is `c_eff = 0.516 × 1.02 = 0.52632` — more than 160 bps higher than the naive `0.51` assumption.
  - Replaced static gating with live-quote fee-aware gating (`edge = p - price * (1 + r) >= 0.006`) and exact external-fee Kelly sizing:
    `f_stake = max(0, (p - c_eff) / ((1 + r) * (1 - c_eff))) * pick_frac(L, side)`.
  - Added `orderbook_audit.jsonl` telemetry to log every window's live `ask`, `c_eff`, `edge`, and `maker`/`taker` classification.

---

## 3. Lookahead Bias, Warm-Up Omission & Sample Dilution in Backtests

- **Root Cause**: Early backtests had three subtle statistical leaks:
  1. Missing 95-day warm-up period before rolling probability estimation.
  2. 1-bar K-line boundary lookahead leakage.
  3. Building unconditional probability tables across mixed trend/counter-trend samples while executing trades exclusively counter to EMA24—diluting the core `L2` bucket and creating artificial losing buckets at `L3`/`L5 UP`.
- **Fix**: Rebuilt `backtest_kelly_15m_honest.py` as a strict Walk-Forward simulator (365-day test window after 95-day warm-up, counter-EMA24 conditional probability tables with 14d/90d blending, `MIN_N14 = 20`, `ALPHA = 0`):
  - **BTC (`G3c_blend`)**: 7,863 bets, 54.8% WR, +3.39% ROI/bet, 27.0% Max DD.
  - **ETH (`G3c_blend_eth`)**: 8,086 bets, 56.1% WR, +6.66% ROI/bet, 35.6% Max DD.

---

## 4. Accounting & Risk-Control Race Conditions in Production

- **High-Water-Mark Drawdown Bug**: `startup_reconcile()` previously allowed `eq_peak_bal` to adjust downward on restart, silently neutralizing the 25% max-drawdown hard stop across restarts.
  - **Fix**: Enforced **rise-only** high-water-mark reconciliation, verified in `tests_fix3.py` (`TestPeakNeverDown`).
- **Post-Redemption Bankroll Double-Counting**: Immediately after auto-redemption succeeded, stale `claimable` cache values overlapped with the updated wallet balance, temporarily inflating `bankroll` and oversizing the next Kelly bet.
  - **Fix**: Updated `resolve_bankroll()` to trust wallet-only balance immediately after confirmed redemption; verified `0.000000` reconciliation drift across dual live accounts on restart.
