
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每日更新凯利分档胜率表（5m + 15m）
   口径：14 天 + 90 天各半混合
   p = 0.5*p14 + 0.5*p90（单窗口样本不足时退回另一个）
   用法: python update_kelly_p.py [5m|15m]  不带参数则两个都更新
"""
import json, os, sys, time, urllib.request
from datetime import datetime, timezone, timedelta
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

WD = os.getenv("BOT_BASE_DIR", ".")
LOG = os.path.join(WD, "kelly_p_update.log")
DAYS = 90
W_FAST, W_SLOW = 14, 90
MIN_EDGE = 0.006
MIN_N = 10
MIN_N14 = 20          # 14d 窗口提高门槛，避免小样本噪声
ALPHA = 0.0           # 0=不收缩（G3c 验证后暂关）
COND_TREND = os.environ.get("KELLY_COND_TREND", "1") == "1"   # 逆 EMA24 条件建表
PURE90 = os.environ.get("KELLY_PURE90", "0") == "1"           # 1=纯90d，0=14/90 混合
PRIOR = {"2":52.02,"3":53.44,"4":54.70,"5":54.93,"6":55.97,"7":54.82,"8":57.16,"9":58.57,"10":59.74}
TZ = timezone(timedelta(hours=8))
TF_CFG = {"5m": (300000, ""), "15m": (900000, "_15m")}

def log(s):
    line = f"[{datetime.now(TZ).strftime('%m-%d %H:%M:%S')}] {s}"
    try:
        if sys.stdout: print(line, flush=True)
    except Exception:
        pass
    try:
        with open(LOG, "a", encoding="utf-8") as f: f.write(line + "\n")
    except Exception:
        pass

def fetch_klines(days, interval, step, symbol="BTCUSDT"):
    now = int(time.time()*1000)
    start = (now - days*86400000)//step*step
    out = []; cur = start
    while cur < now:
        url = ("https://data-api.binance.vision/api/v3/klines?symbol=" + symbol + "&interval=" + interval +
               f"&startTime={cur}&endTime={cur+999*step}&limit=1000")
        d = None
        for attempt in range(3):
            try:
                with urllib.request.urlopen(url, timeout=20) as r:
                    d = json.loads(r.read().decode())
                break
            except Exception:
                d = None; time.sleep(1.5*(attempt+1))
        if not d: break
        out += d
        if len(d) < 1000: break
        cur = d[-1][0] + step
        time.sleep(0.1)
    return out

def _ema24(closes):
    out = [None] * len(closes)
    k = 2.0 / 25.0
    for i in range(len(closes)):
        lo = max(0, i - 47)
        if i - lo + 1 < 24:
            continue
        e = closes[lo]
        for j in range(lo + 1, i + 1):
            e = e * (1 - k) + closes[j] * k
        out[i] = e
    return out


def analyse(ks):
    now = int(time.time()*1000)
    ks = [k for k in ks if int(k[6]) <= now and int(k[6]) > now - DAYS*86400000]
    d = [1 if float(k[4])>float(k[1]) else (-1 if float(k[4])<float(k[1]) else 0) for k in ks]
    _cl = [float(k[4]) for k in ks]
    _ema = _ema24(_cl) if COND_TREND else [None] * len(_cl)
    per = {}
    for i in range(3, len(d)-1):
        if d[i] == 0: continue
        L = 1; j = i-1
        while j >= 0 and d[j] == d[i]:
            L += 1; j -= 1
        if L < 2: continue
        key = str(min(L, 10))
        b = per.setdefault(key, {"n14":0,"w14":0,"n90":0,"w90":0,
                                 "n14u":0,"w14u":0,"n14d":0,"w14d":0,
                                 "n90u":0,"w90u":0,"n90d":0,"w90d":0})
        age_days = (now - int(ks[i][6]))/86400000.0
        win = (d[i+1] == -d[i])
        side = "u" if d[i] == -1 else "d"   # d[i]=-1 跌连 -> 押涨(up)
        if COND_TREND:
            e = _ema[i]
            if e is None:
                continue
            allowed = "d" if _cl[i] > e else "u"
            if side != allowed:
                continue
        if age_days <= W_FAST:
            b["n14"] += 1
            b["n14"+side] += 1
            if win:
                b["w14"] += 1; b["w14"+side] += 1
        if age_days <= W_SLOW:
            b["n90"] += 1
            b["n90"+side] += 1
            if win:
                b["w90"] += 1; b["w90"+side] += 1
    return per

def run(tf, asset="BTC"):
    asset = str(asset or "BTC").upper()
    if asset not in ("BTC", "ETH"):
        asset = "BTC"
    step, sfx = TF_CFG[tf]
    out = os.path.join(WD, "kelly_p_table_%s%s.json" % (asset, sfx))
    ks = fetch_klines(DAYS, tf, step, symbol=asset + "USDT")
    if len(ks) < 500:
        log("%s %s 拉取失败，保留旧表" % (asset, tf)); return
    per = analyse(ks)
    table = {"updated_at": datetime.now(TZ).isoformat(timespec="seconds"),
             "asset": asset, "symbol": asset + "USDT",
             "timeframe": tf, "days": DAYS, "windows": [W_FAST, W_SLOW], "blend": "0.5/0.5",
             "window_bars": len(ks), "min_edge": MIN_EDGE, "min_n": MIN_N, "min_n14": MIN_N14, "alpha": ALPHA, "cond_trend": COND_TREND, "pure90": PURE90,
             "prior_source": "9y(仅参考)", "levels": {}}
    for key in sorted(per, key=lambda x: int(x)):
        b = per[key]
        def smooth(n, w):
            """Beta(alpha*0.5, alpha*0.5) 收缩；n=0 时返回 None"""
            if n <= 0:
                return None
            return (w + ALPHA * 0.5) / (n + ALPHA)

        p14_raw = (b["w14"]/b["n14"]) if b["n14"] >= MIN_N14 else None
        p90_raw = (b["w90"]/b["n90"]) if b["n90"] >= MIN_N else None
        p14s = smooth(b["n14"], b["w14"]) if b["n14"] >= MIN_N14 else None
        p90s = smooth(b["n90"], b["w90"]) if b["n90"] >= MIN_N else None
        if PURE90:
            if p90s is None: continue
            p = p90s
        else:
            if p14s is None and p90s is None: continue
            if p14s is None: p = p90s
            elif p90s is None: p = p14s
            else: p = 0.5*p14s + 0.5*p90s
        if p14_raw is None and p90_raw is None:
            p_raw = p
        elif p14_raw is None:
            p_raw = p90_raw
        elif p90_raw is None:
            p_raw = p14_raw
        else:
            p_raw = 0.5*p14_raw + 0.5*p90_raw

        def blend_side_s(nf, wf, ns, ws):
            a = smooth(nf, wf) if nf >= MIN_N14 else None
            c = smooth(ns, ws) if ns >= MIN_N else None
            if a is None and c is None: return None
            if a is None: return c
            if c is None: return a
            return 0.5*a + 0.5*c

        def blend_side_raw(nf, wf, ns, ws):
            a = (wf/nf) if nf >= MIN_N14 else None
            c = (ws/ns) if ns >= MIN_N else None
            if a is None and c is None: return None
            if a is None: return c
            if c is None: return a
            return 0.5*a + 0.5*c

        p_up = blend_side_s(b["n14u"], b["w14u"], b["n90u"], b["w90u"])
        p_dn = blend_side_s(b["n14d"], b["w14d"], b["n90d"], b["w90d"])
        p_up_raw = blend_side_raw(b["n14u"], b["w14u"], b["n90u"], b["w90u"])
        p_dn_raw = blend_side_raw(b["n14d"], b["w14d"], b["n90d"], b["w90d"])
        p14u = smooth(b["n14u"], b["w14u"]) if b["n14u"] >= MIN_N14 else None
        p90u = smooth(b["n90u"], b["w90u"]) if b["n90u"] >= MIN_N else None
        p14d = smooth(b["n14d"], b["w14d"]) if b["n14d"] >= MIN_N14 else None
        p90d = smooth(b["n90d"], b["w90d"]) if b["n90d"] >= MIN_N else None

        table["levels"][key] = {"n14": b["n14"], "p14": round(p14s,4) if p14s is not None else None, "p14_raw": round(p14_raw,4) if p14_raw is not None else None,
                                "p_raw": round(p_raw,4), "p_smooth": round(p,4),
                                "n90": b["n90"], "p90": round(p90s,4) if p90s is not None else None, "p90_raw": round(p90_raw,4) if p90_raw is not None else None,
                                "n": b["n90"], "p": round(p,4),
                                "n_up": b["n90u"], "n_down": b["n90d"],
                                "n14_up": b["n14u"], "n14_down": b["n14d"],
                                "p_up": round(p_up,4) if p_up is not None else None,
                                "p_down": round(p_dn,4) if p_dn is not None else None,
                                "p14_up": round(p14u,4) if p14u is not None else None,
                                "p90_up": round(p90u,4) if p90u is not None else None,
                                "p14_down": round(p14d,4) if p14d is not None else None,
                                "p90_down": round(p90d,4) if p90d is not None else None,
                                "raw_pct": round(p*100,2), "prior_pct": float(PRIOR.get(key, 56.0)),
                                "trade": bool(p - 0.51 * 1.02 >= MIN_EDGE)}
    json.dump(table, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
    log("[%s/%s] 更新完成 窗口=%d根 混合=%d/%d -> %s" % (asset, tf, len(ks), W_FAST, W_SLOW, os.path.basename(out)))
    for k, v in sorted(table["levels"].items(), key=lambda x: int(x[0])):
        log("  [%s/%s] L=%s n14=%d p14=%s n90=%d p90=%s -> p=%.2f%% %s" % (
            asset, tf, k, v["n14"], ("%.1f%%"%(v["p14"]*100)) if v["p14"] is not None else "-",
            v["n90"], ("%.1f%%"%(v["p90"]*100)) if v["p90"] is not None else "-",
            v["p"]*100, "交易" if v["trade"] else "跳过"))

def main():
    args = sys.argv[1:]
    tfs = [a for a in args if a in TF_CFG] or ["5m", "15m"]
    assets = ["BTC", "ETH"]
    for a in args:
        if a.upper().startswith("ASSETS="):
            assets = [x.strip().upper() for x in a.split("=", 1)[1].split(",") if x.strip()]
    for tf in tfs:
        for asset in assets:
            if asset in ("BTC", "ETH"):
                run(tf, asset)

if __name__ == "__main__":
    import traceback
    try:
        main()
    except Exception:
        log("异常: " + traceback.format_exc().replace("\n"," | ")[:500])
        sys.exit(1)
