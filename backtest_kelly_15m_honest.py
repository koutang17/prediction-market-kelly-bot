#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""诚实回测：对齐实盘 EMA24 过滤、90 天预热、无未来泄露、含费率凯利

实测费率口径（依据 BAW 订单回执）：
  成交额 filledUsdtAmount / (filledShareQty × price) ≈ 1.000（maker）或 1.020（taker）
  结算时赢家按 1.000 USDT/份 兑付，无兑付费
  → 采用「外扣」：成本 = 注额 × (1 + r)，r 仅对 taker 生效；付盈 = 份数 × 1.0
  → 等效成本 c_eff = PRICE × (1 + r)，入场门槛 p − c_eff ≥ MIN_EDGE
  → 凯利 f = max(0, (p − c_eff) / ((1 + r) × (1 − c_eff))) × 分档系数
"""
import json, os, sys, time, urllib.request
from datetime import datetime, timedelta, timezone

try:
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
except Exception:
    pass

TZ = timezone(timedelta(hours=8))
OUT_DIR = os.path.dirname(os.path.abspath(__file__))
BANK0 = float(os.environ.get("BANK0", "300"))
MAX_PCT = float(os.environ.get("MAX_PCT", "0.02"))
MAX_STAKE = float(os.environ.get("MAX_STAKE", "20"))
MIN_STAKE = 1.0
MIN_EDGE = float(os.environ.get("MIN_EDGE", "0.006"))
MIN_N = 10
MIN_N14 = 20
ALPHA = float(os.environ.get("ALPHA", "20"))
DD_PCT = float(os.environ.get("DD_PCT", "60"))
NO_STOP = os.environ.get("NO_STOP") == "1"
FRACS = {"2": 0.25, "3": 0.25, "4": 0.25, "5": 0.25, "6": 0.25,
         "7": 0.25, "8": 0.25, "9": 0.25, "10": 0.25}


def klines(symbol, interval, start_ms, end_ms, step):
    out = []; cur = start_ms // step * step
    while cur < end_ms:
        url = ("https://data-api.binance.vision/api/v3/klines?symbol=%s&interval=%s"
               "&startTime=%d&endTime=%d&limit=1000" % (symbol, interval, cur, cur + 999 * step))
        d = None
        for a in range(4):
            try:
                with urllib.request.urlopen(url, timeout=25) as r:
                    d = json.loads(r.read().decode())
                break
            except Exception:
                time.sleep(1.2 * (a + 1))
        if not d: break
        out += d
        if len(d) < 1000: break
        cur = int(d[-1][0]) + step
        time.sleep(0.08)
    return [{"ot": int(k[0]), "ct": int(k[6]),
             "o": float(k[1]), "c": float(k[4])} for k in out]


def prep(bars):
    n = len(bars)
    d = [1 if b["c"] > b["o"] else (-1 if b["c"] < b["o"] else 0) for b in bars]
    run = [0] * n
    for i in range(n):
        if d[i] == 0:
            run[i] = 0
        elif i > 0 and d[i] == d[i-1]:
            run[i] = run[i-1] + 1
        else:
            run[i] = 1
    # EMA24（实盘口径：最近 48 根已收盘，k=2/25）
    ema = [None] * n
    for i in range(n):
        lo = max(0, i - 47)
        if i - lo + 1 < 24:
            continue
        e = bars[lo]["c"]; k = 2.0 / 25.0
        for j in range(lo + 1, i + 1):
            e = e * (1 - k) + bars[j]["c"] * k
        ema[i] = e
    return d, run, ema


def simulate(bars, d, run, ema, price, fee, min_streak, trend_only, start_idx, end_idx,
             cond_table=False, pure90=False, smooth=True):
    c_eff = price * (1 + fee)
    bank = BANK0; peak = BANK0; cum = 0.0
    dd_max = 0.0; dd_max_amt = 0.0; stopped = False; why = ""
    trades = []
    # 增量维护 14d/90d 样本窗口（walk-forward，无未来数据）
    q90 = []; q14 = []
    c90 = {}; c14 = {}
    jj = 0

    def add(idx):
        if d[idx] == 0 or run[idx] < 2 or idx + 1 >= len(bars):
            return
        L = min(run[idx], 10)
        side = "u" if d[idx] == -1 else "d"
        if cond_table:
            e = ema[idx]
            if e is None:
                return
            allowed = "d" if bars[idx]["c"] > e else "u"
            if side != allowed:
                return
        win = d[idx + 1] == -d[idx]
        for q, c in ((q90, c90), (q14, c14)):
            c.setdefault(L, {}).setdefault(side, [0, 0])
            c[L][side][0] += 1
            c[L][side][1] += 1 if win else 0
            q.append((L, side, win, bars[idx]["ct"]))

    day = start_idx
    while day < end_idx and not stopped:
        dstart = bars[day]["ot"]
        dend = dstart + 86400000
        while jj + 1 < len(bars) and bars[jj + 1]["ct"] < dstart:
            add(jj); jj += 1
        while q90 and (dstart - q90[0][3]) > 90 * 86400000:
            L, side, win, _ = q90.pop(0)
            c90[L][side][0] -= 1; c90[L][side][1] -= 1 if win else 0
        while q14 and (dstart - q14[0][3]) > 14 * 86400000:
            L, side, win, _ = q14.pop(0)
            c14[L][side][0] -= 1; c14[L][side][1] -= 1 if win else 0
        ptab = {}
        for L in set(list(c90.keys()) + list(c14.keys())):
            ptab[L] = {}
            for side in ("u", "d"):
                n14, w14 = c14.get(L, {}).get(side, [0, 0])
                n90, w90 = c90.get(L, {}).get(side, [0, 0])
                def _sm(n, w):
                    if n <= 0:
                        return None
                    if smooth and ALPHA > 0:
                        return (w + ALPHA * 0.5) / (n + ALPHA)
                    return w / n
                if pure90:
                    ptab[L][side] = (w90 / n90) if n90 >= MIN_N else None
                    continue
                a = _sm(n14, w14) if n14 >= MIN_N14 else None
                c = _sm(n90, w90) if n90 >= MIN_N else None
                ptab[L][side] = c if a is None else (a if c is None else 0.5 * a + 0.5 * c)
        i = day
        while i < end_idx and bars[i]["ot"] < dend:
            if d[i] == 0 or run[i] < min_streak or i + 1 >= len(bars):
                i += 1; continue
            L = min(run[i], 10)
            side = "UP" if d[i] == -1 else "DOWN"
            key = "u" if side == "UP" else "d"
            p = ptab.get(L, {}).get(key)
            if p is None:
                i += 1; continue
            if trend_only:
                e = ema[i]
                if e is None:
                    i += 1; continue
                ok = (side == "DOWN") if bars[i]["c"] > e else (side == "UP")
                if not ok:
                    i += 1; continue
            if p - c_eff < MIN_EDGE:
                i += 1; continue
            f = max(0.0, (p - c_eff) / ((1 + fee) * (1 - c_eff))) * FRACS.get(str(L), 0.25)
            stake = bank * f
            stake = max(MIN_STAKE, min(stake, bank * MAX_PCT, MAX_STAKE, bank))
            if stake < MIN_STAKE:
                i += 1; continue
            cost = stake * (1 + fee)
            shares = stake / price
            win = d[i + 1] == -d[i]
            pnl = (shares - cost) if win else -cost
            bank += pnl; cum += pnl
            peak = max(peak, bank)
            dd_pct = (peak - bank) / peak * 100 if peak > 0 else 0
            dd_amt = peak - bank
            if dd_pct > dd_max: dd_max = dd_pct
            if dd_amt > dd_max_amt: dd_max_amt = dd_amt
            trades.append({"i": i, "L": L, "side": side, "p": p, "stake": stake, "cost": cost,
                           "shares": shares, "win": win, "pnl": pnl, "bank": bank})
            if (not NO_STOP) and dd_pct >= DD_PCT:
                stopped = True; why = "权益回撤 %.1f%%" % dd_pct
                break
            i += 1
        day += 96
    return trades, bank, cum, dd_max, dd_max_amt, stopped, why


def summarize(tag, trades, bank, cum, dd_pct, dd_amt, stopped, why):
    n = len(trades); wins = sum(1 for t in trades if t["win"])
    cost = sum(t["cost"] for t in trades)
    roi = (cum / cost * 100) if cost else 0
    print("%-4s 下注%5d | 胜率%5.1f%% | 投入%9.2fU | 盈亏%+10.2fU | 单注ROI%+6.2f%% | 最大回撤%7.2fU (%.1f%%) | 止损:%s"
          % (tag, n, (100 * wins / n if n else 0), cost, cum, roi, dd_amt, dd_pct,
             (why if stopped else "未触发")))
    return {"tag": tag, "n": n, "wins": wins, "cost": cost, "pnl": cum, "roi": roi,
            "dd_pct": dd_pct, "dd_amt": dd_amt, "stopped": stopped, "why": why}


def breakdown(tag, trades):
    print("\n[%s] 按档位/方向拆分" % tag)
    agg = {}
    for t in trades:
        k = (t["L"], t["side"])
        a = agg.setdefault(k, {"n": 0, "w": 0, "pnl": 0.0, "cost": 0.0})
        a["n"] += 1; a["w"] += 1 if t["win"] else 0
        a["pnl"] += t["pnl"]; a["cost"] += t["cost"]
    print("  L  方向   笔数   胜率    投入      盈亏      单注ROI")
    for k in sorted(agg):
        a = agg[k]
        print("  %-2d %-5s %5d %6.1f%% %9.2fU %+9.2fU %+7.2f%%" % (
            k[0], k[1], a["n"], 100 * a["w"] / a["n"], a["cost"], a["pnl"],
            (a["pnl"] / a["cost"] * 100) if a["cost"] else 0))


def main():
    symbol = os.environ.get("SYMBOL", "BTCUSDT")
    label = os.environ.get("LABEL", "G3c")
    cond = os.environ.get("COND", "1") == "1"
    pure90 = os.environ.get("PURE90", "1") == "1"
    smooth = os.environ.get("SMOOTH", "0") == "1"
    price = float(os.environ.get("PRICE", "0.516"))
    fee = float(os.environ.get("FEE", "0.02"))
    trend = os.environ.get("TREND", "1") == "1"
    ms = int(os.environ.get("MIN_STREAK", "2"))
    now = datetime.now(TZ)
    END = now
    START = now - timedelta(days=365)
    warm = START - timedelta(days=95)
    step = 900000
    bars = klines(symbol, "15m", int(warm.timestamp() * 1000), int(END.timestamp() * 1000), step)
    print("K线 %d 根 | 预热起 %s | 回测 %s → %s | %s" % (
        len(bars), warm.strftime("%Y-%m-%d"), START.strftime("%Y-%m-%d"), END.strftime("%Y-%m-%d"), symbol))
    print("口径：外扣 taker 2%%、payout=1.0/份、门槛 p-c_eff≥%.3f、条件建表=%s、纯90d=%s、平滑=%s、EMA过滤=%s"
          % (MIN_EDGE, cond, pure90, smooth, trend))
    d, run, ema = prep(bars)
    start_idx = next(k for k, b in enumerate(bars) if b["ot"] >= int(START.timestamp() * 1000))
    t, bank, cum, ddp, dda, stopped, why = simulate(
        bars, d, run, ema, price, fee, ms, trend, start_idx, len(bars) - 1,
        cond_table=cond, pure90=pure90, smooth=smooth)
    summarize(label, t, bank, cum, ddp, dda, stopped, why)
    breakdown(label, t)
    json.dump({"label": label, "symbol": symbol, "bars": len(bars), "cond": cond, "pure90": pure90,
               "smooth": smooth, "price": price, "fee": fee, "min_streak": ms,
               "n": len(t), "pnl": round(cum, 2), "dd_pct": round(ddp, 2), "dd_amt": round(dda, 2),
               "stopped": stopped},
              open(os.path.join(OUT_DIR, "honest_%s.json" % label), "w", encoding="utf-8"),
              ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
