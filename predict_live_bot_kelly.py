#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
币安 Predict 5m — 分数凯利 自动下单机器人
================================================
- 数据: data-api.binance.vision (国内直连)
- 下单: baw CLI (经 proxy-bootstrap)
- 信号: 连续 N 根阳/阴 -> 反向 (默认 8 连)
- 仓位: 分数凯利 stake = 余额 × (p-a)/(1-a) × 分数, 1U 起, 单注上限 5%
- 限价: 0.51u/份; 卖价<0.1不下单
- 挂单未成交: 每个档位最多挂两次，两次都未成交结束周期
- 成交: 等轮次结束, 用 order.realizedPnl 结算
- 通知: notify.py (企业微信), 标题/正文带「凯利」标识
- 配置: account_config_{A|B}_kelly.json; 状态: predict_live_state[_B]_kelly.json
"""
import json, os, sys, time, subprocess, urllib.request, threading, atexit, shutil
import concurrent.futures
from datetime import datetime, timezone, timedelta
from notify import send as _notify_send
import trade_recorder as rec
import lifecycle

NODE=os.getenv("NODE_EXE", "node")
BAW=os.environ.get("BAW_JS", os.getenv("BAW_JS", ""))
BOOT=os.getenv("PROXY_BOOTSTRAP", "proxy/proxy-bootstrap.mjs")
WORKDIR=os.getenv("BOT_BASE_DIR", ".")
ACCOUNT_ID=os.environ.get("ACCOUNT_ID","A")
for _i,_a in enumerate(sys.argv):
    if _a=="--account-id" and _i+1<len(sys.argv):
        ACCOUNT_ID=sys.argv[_i+1]
RUN_TF=os.environ.get("RUN_TF","5m").lower()
for _i,_a in enumerate(sys.argv):
    if _a=="--timeframe" and _i+1<len(sys.argv):
        RUN_TF=sys.argv[_i+1].lower()
RUN_TF="15m" if RUN_TF in ("15m","15","15min") else "5m"
TF_MS=900000 if RUN_TF=="15m" else 300000
TF_LABEL="15m" if RUN_TF=="15m" else "5m"
TF_FILE="_15m" if RUN_TF=="15m" else ""
SIGNAL_CLOSE_MS=0
ACCOUNT_NAME=f"账户{ACCOUNT_ID}"
ACCOUNT_NUM=1 if ACCOUNT_ID=="A" else 2
SUFFIX="" if ACCOUNT_ID=="A" else "_"+ACCOUNT_ID
RUN_TAG=os.environ.get("RUN_TAG","kelly")
SUFFIX=f"{SUFFIX}_{RUN_TAG}{TF_FILE}"
STATE_F=os.path.join(WORKDIR,f"predict_live_state{SUFFIX}.json")
HEARTBEAT_F=os.path.join(WORKDIR,f"heartbeat_{ACCOUNT_ID}{TF_FILE}.json")
CONFIG_F=os.path.join(WORKDIR,f"account_config_{ACCOUNT_ID}_{RUN_TAG}{TF_FILE}.json")
LOG_F=os.path.join(WORKDIR,f"predict_live_log{SUFFIX}.csv")
STOP_F=os.path.join(WORKDIR,f"STOP{SUFFIX}")
PAUSE_F=os.path.join(WORKDIR,f"PAUSE{SUFFIX}")
CYCLE_STOP_F=os.path.join(WORKDIR,f"CYCLE_STOP{SUFFIX}")
REDEEM_F=os.path.join(WORKDIR,f"redeem_state{SUFFIX}.json")
REDEEM_LOCK=threading.Lock()
REDEEM_DONE={}
TZ=timezone(timedelta(hours=8))
CFG={"min_streak":3,"max_losses":5,"base_stake":1.0,"retry_count":1,
     "profit_boost_pct":50.0,"profit_boost_base":100.0,"profit_boost_add":1,"profit_boost_mode":"dynamic",
     "price":0.4,"carry_price":0.45,
     "hard_stop_mode":"none","hard_stop_drawdown":0.0,"hard_stop_drawdown_pct":0.0,"hard_stop_loss_cycles":0,
     "chain":"56","asset":"BTC","symbol":"BTCUSDT","timeframe":TF_LABEL,"mode":"live",
     "sizing_mode":"kelly","kelly_p":0.52,"kelly_frac":0.25,"kelly_max_pct":0.05,"kelly_min_stake":1.0,"kelly_min_edge":0.006,"kelly_max_stake":10.0,"kelly_calc_price":0.51,"counter_trend_only":True,"audit_only":False,"daily_loss_limit_pct":8.0,"fee_rate_taker":0.02,"split_enabled":False,"limit_low":0.48,"limit_high":0.54,"split_high_pct":0.5}
BASE_STAKE=float(os.environ.get("BASE_STAKE","1"))   # 仅作最小注位兜底，不再生成加倍档位

def atomic_write_json(path, data, indent=2):
    """原子写 JSON：临时文件 + flush + fsync + os.replace"""
    import tempfile
    d=os.path.dirname(os.path.abspath(path)) or "."
    fd,tmp=tempfile.mkstemp(prefix=".tmp_",suffix=".json",dir=d)
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as f:
            json.dump(data,f,ensure_ascii=False,indent=indent)
            f.flush(); os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        try:
            if os.path.exists(tmp): os.remove(tmp)
        except Exception:
            pass


def kelly_stake(st, p, price, fee_rate):
    """含费率精确凯利：返回 (stake, c_eff, edge)；edge 不足返回 stake=0（拒单）"""
    f,ce,edge=lifecycle.kelly_f(p,price,fee_rate,float(CFG.get("kelly_min_edge") or 0.006))
    if f<=0: return 0.0,ce,edge
    L=int(st.get("level") or CFG["min_streak"])
    f*=pick_frac(L,st.get('direction'))
    return lifecycle.clamp_stake(float(st.get("bankroll") or 0),f,
                                 float(CFG["kelly_min_stake"]),float(CFG["kelly_max_pct"]),
                                 float(CFG.get("kelly_max_stake") or 0)),ce,edge

def next_stake(st):
    """预估注额（下单前另有实时询价门禁复算）"""
    p=float(st.get("kelly_p") or CFG["kelly_p"])
    price=float(st.get("kelly_calc_price") or CFG.get("kelly_calc_price") or 0.51) or 0.51
    fee=float(CFG.get("fee_rate_taker",0.02))
    stake,ce,edge=kelly_stake(st,p,price,fee)
    if stake<=0:
        stake=float(CFG["kelly_min_stake"])
    return stake

def load_cfg():
    global ACCOUNT_NAME, ACCOUNT_NUM
    try:
        d=json.load(open(CONFIG_F,encoding="utf-8"))
    except Exception:
        return
    try:
        ACCOUNT_NUM=int(d.get("number") or ACCOUNT_NUM)
    except Exception:
        pass
    try:
        nm=str(d.get("name") or ACCOUNT_NAME).strip()
        if 1<=len(nm)<=20: ACCOUNT_NAME=nm
    except Exception:
        pass
    try:
        CFG["min_streak"]=max(2,min(8,int(d.get("min_streak",CFG["min_streak"]))))
        CFG["max_losses"]=max(1,min(12,int(d.get("max_losses",CFG["max_losses"]))))
        CFG["base_stake"]=max(1.0,min(5.0,float(d.get("base_stake",CFG["base_stake"]))))
        a=str(d.get("asset") or CFG["asset"]).upper()
        CFG["asset"]=a if a in ("BTC","ETH") else "BTC"
        CFG["symbol"]=CFG["asset"]+"USDT"
        CFG["retry_count"]=max(0,min(10,int(d.get("retry_count",CFG["retry_count"]))))
        CFG["profit_boost_pct"]=max(0.0,min(1000.0,float(d.get("profit_boost_pct",CFG["profit_boost_pct"]))))
        CFG["profit_boost_base"]=max(0.0,float(d.get("profit_boost_base",CFG["profit_boost_base"])))
        CFG["profit_boost_add"]=max(0,min(3,int(d.get("profit_boost_add",CFG["profit_boost_add"]))))
        m=str(d.get("profit_boost_mode") or "dynamic").lower()
        CFG["profit_boost_mode"]=m if m in ("dynamic","latched") else "dynamic"
        CFG["price"]=round(float(d.get("price",CFG["price"])),2)
        CFG["kelly_calc_price"]=round(max(0.01,min(0.99,float(d.get("kelly_calc_price",CFG.get("kelly_calc_price",0.51))))),2)
        CFG["split_enabled"]=bool(d.get("split_enabled",CFG.get("split_enabled",False)))
        CFG["limit_low"]=round(max(0.01,min(0.99,float(d.get("limit_low",CFG.get("limit_low",0.48))))),2)
        CFG["limit_high"]=round(max(0.01,min(0.99,float(d.get("limit_high",CFG.get("limit_high",0.54))))),2)
        CFG["split_high_pct"]=max(0.1,min(0.9,float(d.get("split_high_pct",CFG.get("split_high_pct",0.5)))))
        CFG["carry_price"]=round(float(d.get("carry_price",CFG["carry_price"])),2)
        m=str(d.get("sizing_mode") or CFG["sizing_mode"]).lower()
        CFG["sizing_mode"]=m if m in ("kelly","martingale") else "kelly"
        if CFG["sizing_mode"]=="kelly":
            CFG["retry_count"]=0
        CFG["kelly_p"]=max(0.5,min(0.7,float(d.get("kelly_p",CFG["kelly_p"]))))
        CFG["kelly_frac"]=max(0.0,min(1.0,float(d.get("kelly_frac",CFG["kelly_frac"]))))
        CFG["kelly_max_pct"]=max(0.001,min(0.2,float(d.get("kelly_max_pct",CFG["kelly_max_pct"]))))
        CFG["kelly_min_stake"]=max(1.0,float(d.get("kelly_min_stake",CFG["kelly_min_stake"])))
        CFG["kelly_min_edge"]=max(0.0,min(0.1,float(d.get("kelly_min_edge",CFG.get("kelly_min_edge",0.005)))))
        CFG["kelly_max_stake"]=max(0.0,float(d.get("kelly_max_stake",CFG.get("kelly_max_stake",10.0))))
        _ct=d.get("counter_trend_only",CFG.get("counter_trend_only",True))
        CFG["counter_trend_only"]= _ct if isinstance(_ct,bool) else str(_ct).lower() in ("true","1","on","yes")
        _ao=d.get("audit_only",CFG.get("audit_only",False))
        CFG["audit_only"]= _ao if isinstance(_ao,bool) else str(_ao).lower() in ("true","1","on","yes")
        mode=str(d.get("hard_stop_mode") or "none").lower()
        CFG["hard_stop_mode"]=mode if mode in ("none","drawdown","drawdown_pct","loss_cycles") else "none"
        CFG["hard_stop_drawdown"]=max(0.0,float(d.get("hard_stop_drawdown") or 0))
        CFG["hard_stop_drawdown_pct"]=max(0.0,float(d.get("hard_stop_drawdown_pct") or 0))
        CFG["daily_loss_limit_pct"]=max(0.0,min(50.0,float(d.get("daily_loss_limit_pct") if d.get("daily_loss_limit_pct") is not None else 8.0)))
        CFG["fee_rate_taker"]=max(0.0,min(0.1,float(d.get("fee_rate_taker") if d.get("fee_rate_taker") is not None else 0.02)))
        CFG["hard_stop_loss_cycles"]=max(0,int(d.get("hard_stop_loss_cycles") or 0))
    except Exception:
        return
try: sys.stdout.reconfigure(encoding="utf-8")
except Exception: pass

def notify_send(title, body):
    title=title.replace("BTC 5m", f"{CFG['asset']} {TF_LABEL}")
    if SIGNAL_CLOSE_MS and any(k in title for k in ("信号","挂单","成交结果","未成交","买单情况说明")):
        title += " · K线收盘 "+datetime.fromtimestamp(SIGNAL_CLOSE_MS/1000,TZ).strftime("%H:%M")
    full=f"[#{ACCOUNT_NUM} {ACCOUNT_NAME}] {title}"
    ok=False
    try:
        ok=bool(_notify_send(full, body))
    except Exception as e:
        ok=False
        log("通知异常 "+str(e)[:120])
    try:
        with open(os.path.join(WORKDIR,f"notify_log{SUFFIX}.jsonl"),"a",encoding="utf-8") as f:
            f.write(json.dumps({"ts":now_ms(),"title":full,"ok":ok,"len":len(body)},ensure_ascii=False)+"\n")
    except Exception:
        pass
    return ok

# ── 凯利专用：文案与统计（本文件不含马丁逻辑）──────────────────────
def mode_name():
    return "凯利"

def cycle_label(cyc, n):
    return f"本次 1 单 · 累计第{cyc}单"

def trade_stats(st):
    b=int(st.get("kelly_bets") or 0); w=int(st.get("kelly_wins") or 0); l=int(st.get("kelly_losses") or 0)
    r=(100.0*w/b) if b else 0.0
    return f"累计: {b} 单 · 胜 {w} · 负 {l} · 胜率 {r:.1f}%"

def sizing_note(st):
    try:
        p=float(st.get("kelly_p") or CFG["kelly_p"])
        a=float(st.get("kelly_calc_price") or CFG.get("kelly_calc_price") or 0.51) or 0.51
        f=max(0.0,(p-a)/(1-a))*float(CFG["kelly_frac"]) if a<1 else 0.0
        bank=float(st.get("bankroll") or 0)
        L=int(st.get("level") or CFG["min_streak"])
        return f"凯利: L{L} · p={p*100:.1f}% · {pick_frac(L,st.get('direction'))*100:.1f}%分数 · 余额{bank:.2f}u · 不加倍"
    except Exception:
        return "凯利: 分数仓位"

def beat(st,note=""):
    try:
        atomic_write_json(HEARTBEAT_F,{"ts":now_ms(),"account":ACCOUNT_ID,"pid":os.getpid(),
                                       "note":note,"state":st},indent=2)
    except Exception: pass

def now_ms(): return int(time.time()*1000)
def fmt(ms): return datetime.fromtimestamp(ms/1000,TZ).strftime("%Y-%m-%d %H:%M:%S")
def log(s): print("["+datetime.now(TZ).strftime("%H:%M:%S")+"] "+s,flush=True)

def baw(*args, timeout=30):
    try:
        env=os.environ.copy()
        env["NODE_COMPILE_CACHE"]=os.path.join(WORKDIR,"node_cache")
        r=subprocess.run([NODE,"--import",BOOT,BAW]+[str(a) for a in args],
                         capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=timeout,env=env,
                         creationflags=subprocess.CREATE_NO_WINDOW)
        t=(r.stdout or "").strip(); i=t.find("{")
        return json.loads(t[i:]) if i>=0 else None
    except Exception as e:
        log("baw异常 "+str(e)[:120]); return None

def klines(limit=12):
    last=None
    for base in ["https://data-api.binance.vision","https://api.binance.com"]:
        url=base+"/api/v3/klines?symbol="+CFG["symbol"]+"&interval="+RUN_TF+"&limit="+str(limit)
        try:
            req=urllib.request.Request(url,headers={"User-Agent":"Mozilla/5.0"})
            d=json.loads(urllib.request.urlopen(req,timeout=20).read())
            return [{"ot":int(k[0]),"o":float(k[1]),"c":float(k[4]),"ct":int(k[6])} for k in d]
        except Exception as e:
            last=e
            try:
                r=subprocess.run(["curl.exe","-sS","--noproxy","*","--max-time","15",url],capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=25,creationflags=subprocess.CREATE_NO_WINDOW)
                if r.returncode==0 and r.stdout.strip():
                    d=json.loads(r.stdout)
                    return [{"ot":int(k[0]),"o":float(k[1]),"c":float(k[4]),"ct":int(k[6])} for k in d]
            except Exception as e2:
                last=e2
    log("K线失败 "+str(last)[:80]); return None

def streak(closed):
    k=int(CFG.get("effective_min_streak",CFG["min_streak"]))
    if len(closed)<k: return None
    lk=closed[-k:]
    if all(b["c"]>b["o"] for b in lk): return "DOWN"
    if all(b["c"]<b["o"] for b in lk): return "UP"
    return None

def streak_run(closed):
    """返回 (方向, 当前连段长度)；长度按严格同向计算，平局打断"""
    k=int(CFG.get("min_streak") or 4)
    if len(closed)<k: return None,0
    def sgn(b):
        return 1 if b["c"]>b["o"] else (-1 if b["c"]<b["o"] else 0)
    d=sgn(closed[-1])
    if d==0: return None,0
    L=0
    for b in reversed(closed):
        if sgn(b)!=d: break
        L+=1
    if L<k: return None,0
    return ("DOWN" if d>0 else "UP"),L

P_TABLE={}
P_TABLE_MTIME=0.0
P_TABLE_META={"asset":None,"updated_at":None,"ok":False,"reason":"未加载"}
P_TABLE_MAX_AGE_H=26.0

def p_table_path(asset=None):
    """按标的分表：kelly_p_table_{ASSET}{tf}.json"""
    a=lifecycle.norm_asset(asset or CFG.get("asset"))
    return os.path.join(WORKDIR,"kelly_p_table_%s%s.json"%(a,TF_FILE))

def _migrate_legacy_table(asset):
    """只对 BTC 做一次性迁移：旧单表复制成 per-asset 表，绝不跨标的复用"""
    if lifecycle.norm_asset(asset)!="BTC": return False
    legacy=os.path.join(WORKDIR,"kelly_p_table_15m.json" if TF_FILE else "kelly_p_table.json")
    newp=p_table_path("BTC")
    if os.path.exists(newp) or not os.path.exists(legacy): return False
    try:
        shutil.copy2(legacy,newp)
        log("分档表迁移: legacy -> %s"%os.path.basename(newp))
        return True
    except Exception:
        return False

def load_p_table():
    global P_TABLE,P_TABLE_MTIME,P_TABLE_META
    a=lifecycle.norm_asset(CFG.get("asset"))
    p=p_table_path(a)
    if not os.path.exists(p):
        _migrate_legacy_table(a)
    try:
        m=os.path.getmtime(p)
        if m!=P_TABLE_MTIME or P_TABLE_META.get("asset")!=a:
            d=json.load(open(p,encoding="utf-8"))
            P_TABLE=d.get("levels") or {}
            P_TABLE_MTIME=m
            P_TABLE_META={"asset":lifecycle.norm_asset(d.get("asset") or a),
                          "updated_at":d.get("updated_at"),"ok":True,"reason":""}
            log("分档表加载[%s]: %s"%(P_TABLE_META["asset"],
                ", ".join("L%s=%.1f%%"%(k,v["p"]*100) for k,v in sorted(P_TABLE.items(),key=lambda x:int(x[0])))))
    except Exception as e:
        P_TABLE={}
        P_TABLE_META={"asset":a,"updated_at":None,"ok":False,"reason":str(e)[:80]}
        log("分档表加载失败(%s): %s"%(a,str(e)[:80]))

def p_table_state():
    """返回 (ok, reason)：标的匹配 + 可加载 + 未过期（26h）"""
    a=lifecycle.norm_asset(CFG.get("asset"))
    if P_TABLE_META.get("asset") not in (None,a):
        return False,"表标的=%s 与当前=%s 不匹配"%(P_TABLE_META.get("asset"),a)
    if not P_TABLE_META.get("ok"):
        return False,P_TABLE_META.get("reason") or "表缺失"
    ua=P_TABLE_META.get("updated_at")
    if ua:
        try:
            t=datetime.fromisoformat(str(ua).replace("Z","+00:00"))
            if t.tzinfo is None: t=t.replace(tzinfo=TZ)
            age=(datetime.now(TZ)-t).total_seconds()/3600.0
            if age>P_TABLE_MAX_AGE_H:
                return False,"表已过期 %.1fh"%age
        except Exception:
            pass
    return True,""

def pick_p(L, side=None):
    """按方向取 p；缺档位/表不可用返回 None（调用方必须跳过，禁止跨标的回退）"""
    ok,_=p_table_state()
    if not ok: return None
    v=P_TABLE.get(str(min(int(L),10)))
    if not v: return None
    if side in ("UP","DOWN"):
        key="p_up" if side=="UP" else "p_down"
        pv=v.get(key)
        if pv is not None: return float(pv)
    pv=v.get("p")
    return float(pv) if pv is not None else None

LEVELS_ENABLED={}
LEVELS_MTIME=0.0

def load_levels():
    global LEVELS_ENABLED,LEVELS_MTIME
    try:
        p=os.path.join(WORKDIR,"kelly_levels_15m.json" if TF_FILE else "kelly_levels.json")
        m=os.path.getmtime(p)
        if m!=LEVELS_MTIME:
            LEVELS_ENABLED=json.load(open(p,encoding="utf-8"))
            LEVELS_MTIME=m
            log("分档开关: "+", ".join("L%s=%s"%(k,"开" if v else "关") for k,v in sorted(LEVELS_ENABLED.items(),key=lambda x:int(x[0]))))
    except Exception:
        pass

def level_enabled(L):
    return bool(LEVELS_ENABLED.get(str(int(L)),True))

SIDES={}
SIDES_MTIME=0.0
def load_sides():
    global SIDES,SIDES_MTIME
    try:
        p=os.path.join(WORKDIR,"kelly_sides_15m.json" if TF_FILE else "kelly_sides.json")
        m=os.path.getmtime(p)
        if m!=SIDES_MTIME:
            SIDES=json.load(open(p,encoding="utf-8"))
            SIDES_MTIME=m
            log("分方向开关: "+", ".join("L%s:%s"%(k,("押跌" if v.get("down",True) else "")+("押涨" if v.get("up",True) else "")) for k,v in sorted(SIDES.items(),key=lambda x:int(x[0]))))
    except Exception:
        pass

def side_enabled(L,side):
    v=SIDES.get(str(int(L)))
    if not v: return True
    return bool(v.get("up" if side=="UP" else "down",True))

KELLY_FRACS={}
FRACS_MTIME=0.0
def load_fracs():
    global KELLY_FRACS,FRACS_MTIME
    try:
        _fp=os.path.join(WORKDIR,"kelly_fracs_15m.json" if TF_FILE else "kelly_fracs.json")
        _m=os.path.getmtime(_fp)
        if _m==FRACS_MTIME:
            return
        raw=json.load(open(_fp,encoding="utf-8"))
        KELLY_FRACS={}
        for k,v in raw.items():
            if isinstance(v,dict):
                KELLY_FRACS[str(k)]={sd:max(0.0,min(1.0,float(v.get(sd,0.3)))) for sd in ("up","down")}
            else:
                f=max(0.0,min(1.0,float(v)))
                KELLY_FRACS[str(k)]={"up":f,"down":f}
        FRACS_MTIME=_m
        log("分档分数: "+", ".join("L%s 押跌%.0f%%/押涨%.0f%%"%(k,v["down"]*100,v["up"]*100) for k,v in sorted(KELLY_FRACS.items(),key=lambda x:int(x[0]))))
    except Exception:
        pass

def pick_frac(L, side=None):
    v=KELLY_FRACS.get(str(min(int(L),10)))
    if v is None: return float(CFG["kelly_frac"])
    if isinstance(v,dict):
        key="up" if side=="UP" else ("down" if side=="DOWN" else "down")
        return float(v.get(key,CFG["kelly_frac"]))
    return float(v)

def sync_bankroll(st):
    try:
        r=baw("wallet","balance","--binanceChainId","56","--json")
        if r and r.get("success"):
            for x in r.get("data") or []:
                if x.get("symbol")=="USDT":
                    st["bankroll"]=float(x.get("balance") or 0)
                    return True
    except Exception:
        pass
    return False

def six_streak(closed):
    if len(closed)<6: return False,None
    l6=closed[-6:]
    up=all(b["c"]>b["o"] for b in l6)
    down=all(b["c"]<b["o"] for b in l6)
    if not up and not down: return False,None
    try: pct=abs((l6[-1]["c"]/l6[0]["o"]-1)*100)
    except Exception: return False,None
    info={"dir":"涨" if up else "跌","pct":pct,"start":l6[0]["ot"],"end":l6[-1]["ot"]}
    return (pct>1.4),info

def update_six_block(st,active,info):
    return   # 凯利版：关闭 6 连风控
    was=bool(st.get("six_block"))
    if active:
        st["six_block"]=True
        st["six_info"]=info
        if not was:
            st["six_skip_notified"]=False
            save_state(st)
            notify_send("BTC 5m 6连风控触发",
                        f"方向: 6连{info['dir']}\n"
                        f"区间: {fmt(info['start'])} → {fmt(info['end'])}\n"
                        f"累计涨跌幅: {info['pct']:.2f}% (>1.4%)\n"
                        f"规则: 本次挂单保留，下一单禁止并重置周期")
        return
    if was:
        st["six_block"]=False
        st["six_skip_notified"]=False
        st["six_info"]=None
        save_state(st)
        log("6连风控解除")

def _market_tf(t):
    tf=str(t.get("timeframe") or "").lower().replace(" ", "")
    if tf in ("15min","15m"): return "15m"
    if tf in ("5min","5m"): return "5m"
    text=(str(t.get("title") or "")+" "+str(t.get("slug") or "")).lower()
    if __import__("re").search(r"(?<!\d)15m(?!\d)",text) or "15 min" in text or "15-min" in text: return "15m"
    if __import__("re").search(r"(?<!\d)5m(?!\d)",text) or "5 min" in text or "5-min" in text: return "5m"
    return tf

def _market_topics(r):
    d=(r or {}).get("data")
    if isinstance(d,dict): return d.get("marketTopics") or []
    if isinstance(d,list): return d
    return []

def market(target_ot=None):
    # 先 search，再 list：近期 BAW 的 up-down 列表过滤会返回空数组
    sources=[
      ["prediction","market","search","--query",CFG["asset"],"--limit","50","--json"],
      ["prediction","market","list","--limit","100","--json"],
      ["prediction","market","list","--l1Category","crypto","--l2Category","up-down","--limit","100","--json"],
    ]
    for args in sources:
        r=baw(*args)
        if not r or not r.get("success"): continue
        for t in _market_topics(r):
            if t.get("symbol")!=CFG["symbol"]: continue
            if _market_tf(t)!=RUN_TF: continue
            ms=t.get("markets") or []
            if not ms or ms[0].get("tradingStatus")!="OPEN": continue
            m=ms[0]
            if target_ot:
                try:
                    st=int(m.get("startDate") or t.get("startDate") or 0)
                    if st and st!=int(target_ot): continue
                except Exception:
                    pass
            out={str(o.get("name","")).upper():o.get("tokenId") for o in m.get("outcomes") or []}
            return {"topicId":t.get("marketTopicId"),"marketId":m.get("marketId"),
                    "up":out.get("UP"),"down":out.get("DOWN"),"question":m.get("question")}
    return None

def best_ask(mid,tid):
    r=baw("prediction","market","order-book","--marketId",mid,"--tokenId",tid,"--json")
    if not r or not r.get("success"): return None
    asks=(r.get("data") or {}).get("asks") or []
    try: return float(sorted(asks,key=lambda x:float(x.get("price",9)))[0]["price"])
    except: return None

def order_by_id(oid):
    r=baw("prediction","order","history","--limit","20","--json")
    if not r or not r.get("success"): return None
    for o in (r.get("data") or {}).get("orders") or []:
        if str(o.get("orderId"))==str(oid): return o
    return None

def load_state():
    if os.path.exists(STATE_F):
        try:
            st=json.load(open(STATE_F,encoding="utf-8"))
            for k,v in {"step":0,"stake":BASE_STAKE,"cum_pnl":0.0,"active":False,"direction":None,
                        "pending":None,"cycle_orders":[],"limit":CFG["price"],
                        "cycle_count":0,"cycle_no":None,"cycle_counted":False,
                        "cycle_start":None,"cycle_pnl":0.0,"cycle_total_stake":0.0,
                        "cycle_order_count":0,"cycle_max_stake":0.0,"last_latency":None,
                        "eq_peak":0.0,"loss_streak":0,"hard_stop_active":False,
                        "hard_stop_reason":"","hard_stop_time":0,"first_attempts":0,
                        "win_cycles":0,"skip_cycles":0,"stop_cycles":0,"stats_init":False,
                        "stop_cooldown_until":0,"profit_boost_active":False,"profit_boost_ratio":0,
                        "asset":CFG["asset"],"base_stake":BASE_STAKE}.items():
                st.setdefault(k,v)
            return st
        except: pass
    return {"step":0,"stake":BASE_STAKE,"cum_pnl":0.0,"active":False,"direction":None,
            "pending":None,"cycle_orders":[],"limit":CFG["price"],
            "cycle_count":0,"cycle_no":None,"cycle_counted":False,
            "cycle_start":None,"cycle_pnl":0.0,"cycle_total_stake":0.0,
            "cycle_order_count":0,"cycle_max_stake":0.0,
            "eq_peak":0.0,"loss_streak":0,"hard_stop_active":False,
            "hard_stop_reason":"","hard_stop_time":0,"first_attempts":0,
            "win_cycles":0,"skip_cycles":0,"stop_cycles":0,"stats_init":False,
            "stop_cooldown_until":0,"profit_boost_active":False,"profit_boost_ratio":0,
            "asset":CFG["asset"],"base_stake":BASE_STAKE}

def save_state(st): atomic_write_json(STATE_F,st,indent=2)

def init_cycle_stats(st):
    if st.get("stats_init"): return
    win=skip=stop=0
    try:
        import csv as _csv
        p=os.path.join(WORKDIR,f"live_cycles_{ACCOUNT_ID}.csv")
        for r in _csv.DictReader(open(p,encoding="utf-8-sig")):
            cat=str(r.get("category") or "").upper()
            res=str(r.get("result") or "").upper()
            if cat=="WIN": win+=1
            elif cat in ("ABORT","SKIP") or "ABORT" in res or "跳过" in r.get("result",""): skip+=1
            else: stop+=1
    except Exception: pass
    st["win_cycles"]=win; st["skip_cycles"]=skip; st["stop_cycles"]=stop
    st["stats_init"]=True
    save_state(st)

def _load_redeem():
    global REDEEM_DONE
    try:
        d=json.load(open(REDEEM_F,encoding="utf-8"))
        if isinstance(d,dict): REDEEM_DONE={str(k):float(v) for k,v in d.items()}
    except Exception: pass

def _save_redeem():
    with REDEEM_LOCK:
        now=time.time()
        items={k:v for k,v in REDEEM_DONE.items() if now-float(v)<86400}
        REDEEM_DONE.clear(); REDEEM_DONE.update(items)
        try: atomic_write_json(REDEEM_F,dict(REDEEM_DONE))
        except Exception: pass

def try_redeem(token, tries=3):
    """结算即时赎回：最多重试 3 次，全部响应落盘 redeem_log"""
    last=None
    for i in range(tries):
        rr=baw("prediction","trade","redeem","--tokenIds",token,"--binanceChainId","56","--json")
        last=rr
        try:
            with open(os.path.join(WORKDIR,f"redeem_log{SUFFIX}.jsonl"),"a",encoding="utf-8") as f:
                f.write(json.dumps({"ts":now_ms(),"token":token,"attempt":i+1,"resp":rr},ensure_ascii=False)+"\n")
        except Exception:
            pass
        if rr and rr.get("success"):
            return True, rr
        time.sleep(5*(i+1))
    return False, last

def remember_redeem(ids):
    with REDEEM_LOCK:
        for x in ids: REDEEM_DONE[str(x)]=time.time()
    _save_redeem()

def redeem_worker():
    _load_redeem()
    while True:
        try:
            phase=time.time()%300
            if phase<20 or phase>285:
                time.sleep(10); continue
            r=baw("prediction","position","list","--tab","PENDING_CLAIM","--limit","50","--json")
            ps=((r or {}).get("data") or {}).get("positions") or []
            now=time.time(); ids=[]
            for p in ps:
                tok=str(p.get("tokenId") or "")
                if tok and now-float(REDEEM_DONE.get(tok,0))>600: ids.append(tok)
            if ids:
                rr=baw("prediction","trade","redeem","--tokenIds",",".join(ids),
                       "--binanceChainId","56","--json")
                if rr and rr.get("success"):
                    remember_redeem(ids)
                    log(f"自动赎回 {len(ids)} 笔")
                    notify_send("BTC 5m 自动赎回",f"已提交 {len(ids)} 笔待领取仓位赎回")
                else:
                    log("自动赎回失败 "+json.dumps(rr,ensure_ascii=False)[:200])
        except Exception as e:
            log("自动赎回异常 "+str(e)[:160])
        time.sleep(90)

def notify_order(st, side, stake, last, ask, order_id, price, mode):
    shares=stake/price
    fee_txt="挂单0费" if mode=="maker" else "吃单2%费"
    ns=int(st.get("level") or CFG["min_streak"])
    sig_txt=f"{ns}连阳" if side=="DOWN" else f"{ns}连阴"
    cyc=st.get("cycle_no") or (int(st.get("cycle_count") or 0)+1)
    step_no=int(st.get("step") or 0)+1
    body=(f"信号K线: {fmt(last['ot'])} ({sig_txt})\n"
          f"方向: 反向{'买跌' if side=='DOWN' else '买涨'}\n"
          f"{cycle_label(cyc,step_no)}\n"
          f"限价: {price}u/份 ({fee_txt}) | 注额: {stake}u | 份数: {shares:.2f}\n"
          f"下单前卖价: {ask}\n"
          f"订单号: {order_id}\n"
          f"状态: {'已挂单，等成交' if mode=='maker' else '立即吃单成交'}\n"
          f"累计: {st.get('cum_pnl',0):+.2f}u")
    notify_send(f"BTC 5m 买单情况说明 · {mode_name()}", body)

def poll_order_report(oid, phase, checks=4, interval=2):
    last=None
    for i in range(checks):
        o=order_by_id(oid) or {}
        status=str(o.get("status") or "UNKNOWN")
        fq=float(o.get("filledShareQty") or 0)
        fu=float(o.get("filledUsdtAmount") or 0)
        avg=(fu/fq) if fq else 0.0
        key=(status,round(fq,2))
        if i==0 or key!=last or i==checks-1:
            notify_send(f"BTC 5m {phase}轮询",
                        f"第{i+1}/{checks}次查询\n状态: {status}\n成交: {fq:.2f}份 @ {avg:.4f}\n订单: {oid}")
        last=key
        if status=="FILLED" and fq>0: break
        time.sleep(interval)

def mark_cycle_filled(st,p):
    if not st.get("cycle_counted"):
        no=int(st.get("cycle_no") or (int(st.get("cycle_count") or 0)+1))
        st["cycle_no"]=no
        st["cycle_count"]=no
        st["cycle_counted"]=True
        st["first_attempts"]=0
        save_state(st)

def sync_profit_boost(st):
    pct=float(CFG.get("profit_boost_pct") or 0)
    base=float(CFG.get("profit_boost_base") or 0)
    add=int(CFG.get("profit_boost_add") or 0)
    cum=float(st.get("cum_pnl") or 0)
    ratio=(cum/base*100.0) if base>0 else 0.0
    active=(pct>0 and base>0 and ratio>=pct)
    if CFG.get("profit_boost_mode")=="latched":
        if active: st["profit_boost_active"]=True
        active=bool(st.get("profit_boost_active"))
    else:
        st["profit_boost_active"]=active
    st["profit_boost_ratio"]=round(ratio,2)
    CFG["effective_min_streak"]=int(CFG["min_streak"])+(add if active else 0)

def sync_asset(st):
    cur=str(st.get("asset") or CFG["asset"]).upper()
    if not (st.get("active") or st.get("pending")):
        cur=CFG["asset"]
    if cur not in ("BTC","ETH"): cur="BTC"
    old=st.get("asset")
    CFG["asset"]=cur; CFG["symbol"]=cur+"USDT"; st["asset"]=cur
    if old!=cur:
        try: save_state(st)
        except Exception: pass

def sync_base(st):
    """凯利版: base_stake 只记录最小注位, 不再生成加倍档位"""
    st["base_stake"]=float(CFG.get("kelly_min_stake") or 1.0)
    if not st.get("active") and not st.get("pending"):
        st["stake"]=next_stake(st)

def hard_stop_check(st):
    mode=CFG.get("hard_stop_mode","none")
    cum=float(st.get("cum_pnl") or 0)
    peak=max(float(st.get("eq_peak") or 0),cum)
    st["eq_peak"]=peak
    reason=""
    # ── 单日亏损硬上限（Phase 2D）──
    try:
        _dl=float(CFG.get("daily_loss_limit_pct") or 0)
        _today=datetime.now(TZ).strftime("%Y-%m-%d")
        _bal=float(st.get("bankroll") or 0)
        if st.get("day_key")!=_today:
            st["day_key"]=_today
            st["day_start_bank"]=_bal
        _start=float(st.get("day_start_bank") or 0)
        if _dl>0 and _start>0:
            _dd=(_start-_bal)/_start*100.0
            if _dd>=_dl:
                reason=f"当日亏损 {_dd:.1f}% ≥ {_dl:.1f}%（当日基准 {_start:.2f}u → 现 {_bal:.2f}u）"
    except Exception:
        pass
    if mode=="drawdown":
        lim=float(CFG.get("hard_stop_drawdown") or 0)
        dd=max(0.0,peak-cum)
        if lim>0 and dd>=lim:
            reason=f"最大回撤 {dd:.2f}u ≥ {lim:.2f}u"
    elif mode=="drawdown_pct":
        # 按“历史最高权益”的百分比回撤止损（峰值 = bankroll 历史最大值）
        lim=float(CFG.get("hard_stop_drawdown_pct") or 0)
        bal=float(st.get("bankroll") or 0)
        pk=max(float(st.get("eq_peak_bal") or 0),bal)
        if pk>0:
            st["eq_peak_bal"]=pk
        dd=((pk-bal)/pk*100) if pk>0 else 0.0
        if lim>0 and pk>0 and dd>=lim:
            reason=f"权益回撤 {dd:.1f}% ≥ {lim:.1f}%（历史最高 {pk:.2f}u → 现 {bal:.2f}u）"
    elif mode=="loss_cycles":
        lim=int(CFG.get("hard_stop_loss_cycles") or 0)
        ls=int(st.get("loss_streak") or 0)
        if lim>0 and ls>=lim:
            reason=f"连续亏损 {ls} 个周期 ≥ {lim} 个"
    if reason:
        if not st.get("hard_stop_active"):
            st["hard_stop_active"]=True
            st["hard_stop_reason"]=reason
            st["hard_stop_time"]=now_ms()
            save_state(st)
            try: open(PAUSE_F,"a").close()
            except Exception: pass
            notify_send("BTC 5m 硬止损触发",
                        f"原因: {reason}\n机器人已暂停，等待人工处理")
        return True
    if st.get("hard_stop_active"):
        st["hard_stop_active"]=False
        st["hard_stop_reason"]=""
        save_state(st)
    return False

def reset_cycle(st, reason=""):
    st["step"]=0
    st["stake"]=next_stake(st)
    st["active"]=False
    st["direction"]=None
    st["pending"]=None
    st["cycle_no"]=None
    st["cycle_counted"]=False
    st["cycle_start"]=None
    st["cycle_pnl"]=0.0
    st["cycle_total_stake"]=0.0
    st["cycle_order_count"]=0
    st["cycle_max_stake"]=0.0
    st["first_attempts"]=0
    st["limit"]=CFG["price"]
    save_state(st)
    if reason: log("周期重置: "+reason)

def record_reset(st, reason, category="ABORT"):
    cyc=st.get("cycle_no")
    if not cyc: return
    try:
        rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{
            "cycle_no":cyc,"start_time":rec.ts(st.get("cycle_start")),
            "end_time":rec.ts(),"direction":st.get("direction"),
            "result":reason,"category":category,
            "orders":st.get("cycle_order_count") or 0,
            "max_stake":st.get("cycle_max_stake") or 0,
            "total_stake":st.get("cycle_total_stake") or 0,
            "pnl":float(st.get("cycle_pnl") or 0),"counted":False})
        if category=="SKIP":
            st["skip_cycles"]=int(st.get("skip_cycles") or 0)+1
    except Exception:
        pass

def cancel_order(oid):
    r=baw("prediction","trade","cancel","--orderIds",oid,"--json")
    log(f"撤单 {oid}: {json.dumps(r,ensure_ascii=False)[:200]}")
    return r

def six_block_skip(st):
    return False   # 凯利版：不做 6 连风控
    if not st.get("six_block"): return False
    if not st.get("six_skip_notified"):
        info=st.get("six_info") or {}
        notify_send("BTC 5m 6连风控生效",
                    f"6连{info.get('dir','')} 累计 {float(info.get('pct') or 0):.2f}%\n"
                    f"本次已有挂单不受影响；下一次挂单已跳过\n"
                    f"{mode_name()}周期重置，等待新信号")
        st["six_skip_notified"]=True
    record_reset(st,"6连风控阻止下一单","SKIP")
    reset_cycle(st,"6连风控阻止下一单")
    return True

def recent_placed_order(mid, side, price, seconds=120):
    r=baw("prediction","order","history","--limit","10","--json")
    if not r or not r.get("success"): return None
    for o in (r.get("data") or {}).get("orders") or []:
        try:
            if int(o.get("marketId") or 0)!=int(mid): continue
            if str(o.get("outcome") or "").upper()!=side.upper(): continue
            if abs(float(o.get("price") or 0)-float(price))>0.0001: continue
            if int(o.get("createTime") or 0) < now_ms()-seconds*1000: continue
            if str(o.get("status") or "").upper() in ("CANCELLED","FAILED","EXPIRED"): continue
            return o
        except Exception: continue
    return None

def place(st, last, side, stake, prefetched=None):
    if not acquire_order_lock():
        log("另一进程正在下单，本次跳过，避免重复订单")
        return False
    try:
        if CFG.get("split_enabled"):
            return _place_split(st, last, side, stake, prefetched)
        return _place(st, last, side, stake, prefetched)
    finally:
        release_order_lock()

def audit_orderbook(st,last,side,p,ask,limit_price,mode,ce,edge,stake,action,skip_reason=""):
    try:
        row={"ts":now_ms(),"signal_ot":int(last["ot"]),"asset":CFG.get("asset"),
             "L":int(st.get("level") or 0),"side":side,"p":round(float(p),4),
             "ask":round(float(ask),4),"limit_price":float(limit_price),"mode":mode,
             "c_eff":round(float(ce),4),"edge":round(float(edge),4),"stake":float(stake),
             "action":action,"skip_reason":skip_reason}
        with open(os.path.join(WORKDIR,f"orderbook_audit{SUFFIX}.jsonl"),"a",encoding="utf-8") as f:
            f.write(json.dumps(row,ensure_ascii=False)+"\n")
    except Exception:
        pass

def shadow_order(st, last, side, prefetched=None):
    """audit_only 影子模式：只询价 + 落盘，绝不下单、不写 pending"""
    try:
        target=last["ot"]+TF_MS
        m=prefetched
        if not m:
            m=market(target)
        if not m:
            log("影子模式：找不到对应市场，跳过")
            return False
        token=m["up"] if side=="UP" else m["down"]
        limit_price=float(CFG.get("price") or 0.51)
        stake=max(float(CFG.get("kelly_min_stake") or 1.0),1.0)
        q=baw("prediction","trade","quote","--binanceChainId",CFG["chain"],"--tokenId",token,
              "--marketTopicId",m["topicId"],"--side","BUY","--amount",f"{stake:.2f}",
              "--orderType","LIMIT","--priceLimit",str(limit_price),"--json")
        if not q or not q.get("success"):
            log("影子模式：报价失败 "+json.dumps(q,ensure_ascii=False)[:150])
            return False
        qd=q["data"]
        ask=float(qd.get("lastPrice") or 0)
        mode="maker" if ask>limit_price else "taker"
        fee=float(CFG.get("fee_rate_taker",0.02)) if mode=="taker" else 0.0
        ref=ask if mode=="taker" else limit_price
        p=float(st.get("kelly_p") or 0)
        kstake,ce,edge=kelly_stake(st,p,ref,fee)
        action="shadow_pass" if kstake>0 else "shadow_skip"
        audit_orderbook(st,last,side,p,ask,limit_price,mode,ce,edge,kstake,action,
                        "" if kstake>0 else "edge<min_edge")
        log(f"影子 {CFG.get('asset')} L={st.get('level')} {side} ask={ask:.4f} {mode} "
            f"c_eff={ce:.4f} edge={edge:+.4f} stake={kstake} → {action}")
        return True
    except Exception as e:
        log("影子模式异常: "+str(e)[:100])
        return False

def _place(st, last, side, stake, prefetched=None):
    global SIGNAL_CLOSE_MS
    try: SIGNAL_CLOSE_MS=int(last["ot"])+TF_MS
    except Exception: pass
    # 每次下单前按最新 bankroll 重算，避免结算后仍用旧注额
    if CFG.get("sizing_mode","kelly")=="kelly":
        stake=next_stake(st)
    t_place0=time.time()
    target=last["ot"]+TF_MS
    before_place=round(t_place0-target/1000,2)
    m=prefetched
    deadline=time.time()+120
    last_log=0
    while time.time()<deadline:
        if m: break
        m=market(target)
        if m: break
        if time.time()-last_log>15:
            log("新市场未出现, 继续重试(最多2分钟)...")
            last_log=time.time()
        time.sleep(0.2)
    if not m:
        log("2分钟内找不到BTC 5m市场")
        notify_send("BTC 5m 信号", f"出现{CFG['min_streak']}连{'阳' if side=='DOWN' else '阴'}信号，但2分钟内找不到对应市场，未下单")
        return False
    t_market=time.time()
    token=m["up"] if side=="UP" else m["down"]
    base_limit=float(st.get("limit") or CFG["price"])
    # 下单前去重：同一市场/方向/限价已有订单，直接接管，避免双进程重复下单
    try:
        exist=recent_placed_order(m["marketId"],side,base_limit,seconds=120)
        if exist and exist.get("orderId"):
            oid=str(exist.get("orderId"))
            st["pending"]={"orderId":oid,"side":side,"stake":stake,"signal_ot":last["ot"],
                           "target_ot":last["ot"]+TF_MS,"price":base_limit,
                           "ask_at_order":float(exist.get("price") or 0),"step":int(st.get("step") or 0),
                           "tokenId":token,"mode":"maker",
                            **lifecycle.pending_meta(CFG["asset"],CFG["symbol"],m)}
            save_state(st)
            log(f"发现同市场已有订单 {oid}，接管，不再重复下单")
            return True
    except Exception as e:
        log("下单前去重检查失败 "+str(e)[:80])
    # 快路径：先quote，大多数情况不再单独查盘口
    t_quote=time.time()
    q=baw("prediction","trade","quote","--binanceChainId",CFG["chain"],"--tokenId",token,
          "--marketTopicId",m["topicId"],"--side","BUY","--amount",f"{stake:.2f}",
          "--orderType","LIMIT","--priceLimit",str(base_limit),"--json")
    if not q or not q.get("success"):
        log("报价失败 "+json.dumps(q,ensure_ascii=False)[:200])
        notify_send("BTC 5m 信号", f"出现{CFG['min_streak']}连{'阳' if side=='DOWN' else '阴'}信号，但报价失败，未下单")
        return False
    qd=q["data"]; qid=qd["quoteId"]; slip=qd.get("slippageBps",1000)
    lastp=float(qd.get("lastPrice") or 0)
    ask=lastp
    # 只有价格接近0.1时才额外查盘口，避免每次多一次CLI启动
    if lastp<=0.15:
        a=best_ask(m["marketId"],token)
        if a is not None: ask=a
    limit_price=base_limit
    mode="maker" if ask>base_limit else "taker"
    # ── 实时询价门禁（Phase 2A）：用真实 ask 重算含费率边际与注额 ──
    _fee=float(CFG.get("fee_rate_taker",0.02)) if mode=="taker" else 0.0
    _fill_ref=ask if mode=="taker" else base_limit
    _p_now=float(st.get("kelly_p") or 0)
    _stake2,_ce,_edge=kelly_stake(st,_p_now,_fill_ref,_fee)
    _skip_reason=""
    if _stake2<=0:
        _skip_reason=("c_eff>=1" if _ce>=1.0 else "edge=%.4f<min_edge"%_edge)
    audit_orderbook(st,last,side,_p_now,ask,base_limit,mode,_ce,_edge,_stake2,
                    "place" if _stake2>0 else "skip",_skip_reason)
    if _stake2<=0:
        log(f"实时门禁拦截 L={st.get('level')} {side} p={_p_now:.4f} ask={ask:.4f} "
            f"c_eff={_ce:.4f} edge={_edge:+.4f} ({_skip_reason})")
        notify_send("BTC 5m 实时门禁跳过",
                    f"标的 {CFG.get('asset')} L={st.get('level')} {side}\n"
                    f"p={_p_now:.4f} ask={ask:.4f} 模式={mode}\n"
                    f"c_eff={_ce:.4f} edge={_edge:+.4f}\n未下单（{_skip_reason}）")
        return False
    if abs(_stake2-float(stake))>0.05:
        log(f"实时门禁调整注额 {stake:.2f}u → {_stake2:.2f}u（{mode} ask={ask:.3f}）")
        _q2=baw("prediction","trade","quote","--binanceChainId",CFG["chain"],"--tokenId",token,
                "--marketTopicId",m["topicId"],"--side","BUY","--amount",f"{_stake2:.2f}",
                "--orderType","LIMIT","--priceLimit",str(base_limit),"--json")
        if _q2 and _q2.get("success"):
            qid=_q2["data"]["quoteId"]; slip=_q2["data"].get("slippageBps",slip)
            stake=_stake2
    quote_sec=time.time()-t_quote
    log(f"quote耗时 {quote_sec:.1f}s 参考卖价 {ask:.2f} 模式 {mode}")
    t_before_place=time.time()
    p=baw("prediction","trade","place-order","--quoteId",qid,"--orderType","LIMIT",
          "--priceLimit",str(limit_price),"--slippageBps",slip,"--json")
    if not p or not p.get("success"):
        log("下单失败 "+json.dumps(p,ensure_ascii=False)[:200])
        time.sleep(2)
        o=recent_placed_order(m["marketId"],side,limit_price)
        if o and o.get("orderId"):
            oid=str(o.get("orderId"))
            st["pending"]={"orderId":oid,"side":side,"stake":stake,"signal_ot":last["ot"],
                           "target_ot":last["ot"]+TF_MS,"price":limit_price,"ask_at_order":ask,
                           "step":int(st.get("step") or 0),"tokenId":token,"mode":mode,
                           **lifecycle.pending_meta(CFG["asset"],CFG["symbol"],m)}
            save_state(st)
            notify_send("BTC 5m 已挂单", f"下单返回网络错误，但已在订单历史找到订单\n订单: {oid}\n方向: {side}\n注额: {stake}u")
            return True
        notify_send("BTC 5m 信号", f"出现{CFG['min_streak']}连{'阳' if side=='DOWN' else '阴'}信号，但下单失败，下一轮自动重试")
        return False
    oid=(p.get("data") or {}).get("orderId")
    st["cycle_order_count"]=int(st.get("cycle_order_count") or 0)+1
    st["cycle_total_stake"]=float(st.get("cycle_total_stake") or 0)+float(stake)
    st["cycle_max_stake"]=max(float(st.get("cycle_max_stake") or 0),float(stake))
    st["pending"]={"orderId":oid,"side":side,"stake":stake,"signal_ot":last["ot"],
                   "target_ot":last["ot"]+TF_MS,"price":limit_price,"ask_at_order":ask,
                   "step":int(st.get("step") or 0),"tokenId":token,"mode":mode,
                   **lifecycle.pending_meta(CFG["asset"],CFG["symbol"],m)}
    save_state(st)
    rec.order(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{
        "cycle_no":st.get("cycle_no"),"order_no":int(st.get("step") or 0)+1,
        "signal_time":fmt(last["ot"]),"order_time":fmt(now_ms()),"order_id":oid,
        "side":side,"stake":stake,"limit_price":limit_price,"mode":mode,
        "ask":ask,"status":"SUBMITTED"})
    elapsed=(now_ms()-int(target))/1000
    st["last_latency"]={"ts":now_ms(),"side":side,"stake":stake,
                        "before":before_place,
                        "market":round(t_market-t_place0,2),
                        "quote":round(quote_sec,2),
                        "place":round(time.time()-t_before_place,2),
                        "total":round(elapsed,2),"price":limit_price,"mode":mode}
    save_state(st)
    log(f"已下单 {side} {stake}u @{limit_price} ({mode}) orderId={oid} 卖价={ask} 延迟{elapsed:.1f}s")
    notify_order(st, side, stake, last, ask, oid, limit_price, mode)
    return True

def notify_split_order(st, side, last, legs):
    ns=int(st.get("level") or CFG["min_streak"])
    sig=f"{ns}连阳" if side=="DOWN" else f"{ns}连阴"
    body=f"信号K线: {fmt(last['ot'])} ({sig})\n方向: 反向{'买跌' if side=='DOWN' else '买涨'}\n"
    taker_u=0.0; maker_u=0.0
    for x in legs:
        pr=float(x.get("price") or 0); ask=float(x.get("ask_at_order") or 0)
        filled=(x.get("fill_type")=="taker") if x.get("fill_type") else (ask>0 and pr>=ask)
        how=(f"立即吃单成交 @{ask:.2f}") if filled else (f"挂单等待成交（限价 {pr:.2f}）")
        if filled: taker_u+=float(x["stake"])
        else: maker_u+=float(x["stake"])
        body+=f"{x['label']}腿: {how} · {x['stake']}u · 订单 {x['orderId']}\n"
    total=sum(x['stake'] for x in legs)
    body+=f"合计委托: {total:.2f}u（吃单 {taker_u:.2f}u / 挂单 {maker_u:.2f}u）\n"
    body+=f"余额: {float(st.get('bankroll') or 0):.2f}u  累计: {st.get('cum_pnl',0):+.2f}u"
    notify_send(f"BTC 5m 两腿挂单 · {mode_name()}",body)

def _place_split(st, last, side, stake, prefetched=None):
    global SIGNAL_CLOSE_MS
    # ── 下单前重算注额 + 防重（Phase 2C.6）──
    if CFG.get("sizing_mode","kelly")=="kelly":
        try: stake=next_stake(st)
        except Exception: pass

    SIGNAL_CLOSE_MS=int(last["ot"])+TF_MS
    target=last["ot"]+TF_MS
    m=prefetched
    deadline=time.time()+120
    while time.time()<deadline:
        if m: break
        m=market(target)
        if m: break
        time.sleep(0.2)
    if not m:
        notify_send("BTC 5m 信号","2分钟内找不到对应市场，未下单")
        return False
    token=m["up"] if side=="UP" else m["down"]
    low=min(float(CFG["limit_low"]),float(CFG["limit_high"]))
    high=max(float(CFG["limit_low"]),float(CFG["limit_high"]))
    # 高价腿不超过当前档位 p - 最小 edge，避免为了成交变成负期望
    try:
        _p=float(st.get("kelly_p") or CFG.get("kelly_p") or 0.52)
        _cap=round(_p-float(CFG.get("kelly_min_edge") or 0.006),2)
        if _cap>=0.1: high=min(high,_cap); low=min(low,max(0.01,high-0.01))
    except Exception: pass
    if abs(high-low)<0.001:
        return _place(st,last,side,stake,prefetched)
    hp=float(CFG.get("split_high_pct") or 0.5)
    hs=round(float(stake)*hp,2); ls=round(float(stake)-hs,2)
    if hs<1 or ls<1:
        return _place(st,last,side,stake,prefetched)
    # ── 防重：同市场已有挂单则接管，避免重复开仓 ──
    try:
        _exist=recent_placed_order(m["marketId"],side,high,seconds=120)
        if _exist and _exist.get("orderId"):
            _oid=str(_exist.get("orderId"))
            st["pending"]={"orderId":_oid,"legs":[{"orderId":_oid,"label":"高","price":high,
                           "stake":round(float(stake)*float(CFG.get("split_high_pct") or 0.5),2),
                           "ask_at_order":float(_exist.get("price") or 0),"tokenId":token,
                           "fill_type":"maker","status":"SUBMITTED"}],
                           "side":side,"stake":stake,"signal_ot":last["ot"],
                           "target_ot":last["ot"]+TF_MS,"price":high,"step":int(st.get("step") or 0),
                           "tokenId":token,"mode":"split",
                           **lifecycle.pending_meta(CFG["asset"],CFG["symbol"],m)}
            save_state(st)
            log(f"两腿防重：接管已有订单 {_oid}，不再重复下单")
            return True
    except Exception as _e:
        log("两腿防重检查失败 "+str(_e)[:80])

    legs=[]; t0=time.time()
    for leg_stake,price,label in ((hs,high,"高"),(ls,low,"低")):
        # 高价腿没有成功挂出时，禁止单独下低价腿，避免只成交低价腿
        if label=="低" and not any(x.get("label")=="高" for x in legs):
            log("高价腿未挂出，放弃低价腿")
            continue
        try:
            q=baw("prediction","trade","quote","--binanceChainId",CFG["chain"],"--tokenId",token,
                  "--marketTopicId",m["topicId"],"--side","BUY","--amount",f"{leg_stake:.2f}",
                  "--orderType","LIMIT","--priceLimit",str(price),"--json")
            if not q or not q.get("success"): continue
            qd=q["data"]; qid=qd["quoteId"]; slip=qd.get("slippageBps",1000)
            ask=float(qd.get("lastPrice") or 0)
            pr=baw("prediction","trade","place-order","--quoteId",qid,"--orderType","LIMIT",
                    "--priceLimit",str(price),"--slippageBps",slip,"--json")
            oid=None
            if pr and pr.get("success"): oid=(pr.get("data") or {}).get("orderId")
            if not oid:
                time.sleep(1)
                ex=recent_placed_order(m["marketId"],side,price)
                if ex: oid=ex.get("orderId")
            if not oid: continue
            _ft=("taker" if (ask>0 and price>=ask) else "maker")
            legs.append({"orderId":str(oid),"label":label,"price":price,"stake":leg_stake,
                         "ask_at_order":ask,"tokenId":token,
                         "fill_type":_ft,"status":("FILLED" if _ft=="taker" else "SUBMITTED")})
            st["cycle_order_count"]=int(st.get("cycle_order_count") or 0)+1
            st["cycle_total_stake"]=float(st.get("cycle_total_stake") or 0)+leg_stake
            st["cycle_max_stake"]=max(float(st.get("cycle_max_stake") or 0),leg_stake)
        except Exception as e:
            log("两腿下单异常 "+str(e)[:100])
    if not legs:
        return False
    st["pending"]={"orderId":legs[0]["orderId"],"legs":legs,"side":side,"stake":round(sum(x["stake"] for x in legs),2),
                   "signal_ot":last["ot"],"target_ot":last["ot"]+TF_MS,"price":legs[0]["price"],
                   "ask_at_order":legs[0].get("ask_at_order",0),"step":int(st.get("step") or 0),
                   "tokenId":token,"mode":"split",
                   **lifecycle.pending_meta(CFG["asset"],CFG["symbol"],m)}
    save_state(st)
    for x in legs:
        try: rec.order(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{"cycle_no":st.get("cycle_no"),"order_no":int(st.get("step") or 0)+1,
            "signal_time":fmt(last["ot"]),"order_time":fmt(now_ms()),"order_id":x["orderId"],
            "side":side,"stake":x["stake"],"limit_price":x["price"],
            "mode":("taker" if x.get("fill_type")=="taker" else "maker"),
            "ask":x.get("ask_at_order"),"status":x.get("status") or "SUBMITTED"})
        except Exception: pass
    log("两腿下单完成 "+", ".join(f"{x['label']} {x['stake']}@{x['price']} {x['orderId']}" for x in legs))
    notify_split_order(st,side,last,legs)
    return True

def find_position(token_id):
    def one(tab):
        r=baw("prediction","position","list","--tab",tab,"--limit","50","--json")
        if not r or not r.get("success"): return None
        for pos in (r.get("data") or {}).get("positions") or []:
            if str(pos.get("tokenId"))==str(token_id): return pos
        return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:
        fs=[ex.submit(one,t) for t in ("PENDING_CLAIM","ENDED","ONGOING")]
        for f in concurrent.futures.as_completed(fs):
            try:
                pos=f.result()
                if pos: return pos
            except Exception:
                pass
    return None

def settle_split(st,p):
    global SIGNAL_CLOSE_MS
    legs=p.get("legs") or []
    end=int(p["target_ot"])+TF_MS
    SIGNAL_CLOSE_MS=int(p.get("signal_ot") or 0)+TF_MS
    # 等待轮次结束，同时每 ~20s 刷新每条腿的真实成交状态，写回 state 供看板展示
    while True:
        left=end+2000-now_ms()
        if left<=0: break
        try:
            changed=False
            for leg in legs:
                o=order_by_id(leg.get("orderId")) or {}
                stt=str(o.get("status") or "").upper()
                fu=float(o.get("filledUsdtAmount") or 0)
                fq=float(o.get("filledShareQty") or 0)
                if stt and stt!=leg.get("status"):
                    leg["status"]=stt; changed=True
                if fu>0 and abs(float(leg.get("filled_usdt") or 0)-fu)>0.0001:
                    leg["filled_usdt"]=fu; leg["filled_shares"]=fq; changed=True
            if changed:
                st["pending"]=p; save_state(st)
        except Exception:
            pass
        time.sleep(min(20.0,max(2.0,left/1000.0)))
    fills=[]; total=0.0
    for leg in legs:
        oid=leg.get("orderId"); o=order_by_id(oid) or {}
        fu=float(o.get("filledUsdtAmount") or 0); fq=float(o.get("filledShareQty") or 0)
        if fu>0:
            fills.append((leg,fu,fq)); total+=fu
        else:
            try: cancel_order(oid)
            except Exception: pass
    if total<=0:
        try:
            rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{"cycle_no":st.get("cycle_no"),"start_time":rec.ts(st.get("cycle_start")),
                "end_time":rec.ts(),"direction":p.get("side"),"result":"跳过","category":"SKIP","orders":0,
                "max_stake":0,"total_stake":0,"pnl":0,"counted":False})
        except Exception: pass
        st["skip_cycles"]=int(st.get("skip_cycles") or 0)+1
        st["cycle_count"]=int(st.get("cycle_count") or 0)+1
        notify_send("BTC 5m 未成交","两腿均未成交，本周期跳过")
        reset_cycle(st,"两腿均未成交")
        return
    pos=find_position(p.get("tokenId"))
    if not pos:
        log("两腿成交后找不到持仓，暂停")
        notify_send("BTC 5m 需要人工检查","两腿有成交但找不到持仓，机器人暂停")
        st["paused"]=True; save_state(st); return
    pnl=pos.get("unrealizedPnl")
    if pnl is None:
        try: pnl=float(pos.get("value") or 0)-float(pos.get("totalCost") or 0)
        except Exception: pnl=0.0
    pnl=float(pnl)
    res="赢" if pnl>0 else "输"
    st["cum_pnl"]=float(st.get("cum_pnl") or 0)+pnl
    st["cycle_pnl"]=float(st.get("cycle_pnl") or 0)+pnl
    # bankroll：先取钱包与待领取，等赎回结果出来后再决定是否叠加 claimable
    # （赎回成功后钱包已入账，claimable 仍有缓存延迟 → 叠加会重复计数，2026-11-27 多记 5.88u）
    _u=None; _cl=0.0; _redeemed=[False]
    try:
        _bb=baw("wallet","balance","--binanceChainId",CFG["chain"],"--json")
        _pp=baw("prediction","position","list","--limit","5","--json")
        if _bb and _bb.get("success"):
            for _x in _bb.get("data") or []:
                if _x.get("symbol")=="USDT": _u=float(_x.get("balance") or 0)
        if _pp and _pp.get("success"):
            _sm=(_pp.get("data") or {}).get("summary") or {}
            _cl=float(_sm.get("totalClaimableAmount") or 0)
    except Exception:
        _u=None
    st["cycle_total_stake"]=round(total,2)
    st["kelly_bets"]=int(st.get("kelly_bets") or 0)+1
    st["kelly_wins"]=int(st.get("kelly_wins") or 0)+(1 if pnl>0 else 0)
    st["kelly_losses"]=int(st.get("kelly_losses") or 0)+(0 if pnl>0 else 1)
    st["win_cycles"]=int(st.get("win_cycles") or 0)+(1 if pnl>0 else 0)
    st["loss_streak"]=0 if pnl>0 else int(st.get("loss_streak") or 0)+1
    st["eq_peak"]=max(float(st.get("eq_peak") or 0),float(st["cum_pnl"]))
    st["stake"]=next_stake(st); st["active"]=False; st["direction"]=None; st["limit"]=CFG["price"]
    try: rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{"cycle_no":st.get("cycle_no"),"start_time":rec.ts(st.get("cycle_start")),
        "end_time":rec.ts(),"direction":p.get("side"),"result":res,"category":"WIN" if pnl>0 else "LOSS",
        "orders":len(fills),"max_stake":max(x[1] for x in fills),"total_stake":total,"pnl":pnl,"counted":True})
    except Exception: pass
    lines="\n".join(f"{leg['label']}腿 {leg['price']} · 成交{fu:.2f}u" for leg,fu,fq in fills)
    body=(f"两腿成交\n{lines}\n合计成交: {total:.2f}u\n本轮盈亏: {pnl:+.2f}u\n"
          f"余额: {float(st.get('bankroll') or 0):.2f}u\n策略累计: {st['cum_pnl']:+.2f}u\n"
          f"凯利: {st.get('kelly_bets')}注 ({st.get('kelly_wins')}胜/{st.get('kelly_losses')}负)\n下一单: {st['stake']}u")
    # ── 结算收尾补齐（Phase 2C.6）──
    try:
        mark_cycle_filled(st,p)
    except Exception:
        pass
    try:
        st["cycle_count"]=int(st.get("cycle_count") or 0)+1
        _lvk=str(int(st.get("level") or 0))
        _sdk="up" if (p.get("side") or st.get("direction"))=="UP" else "down"
        _S=st.setdefault("stats",{}); _Lv=_S.setdefault(_lvk,{})
        _Sd=_Lv.setdefault(_sdk,{"n":0,"w":0,"pnl":0.0})
        _Sd["n"]=int(_Sd.get("n") or 0)+1
        _Sd["w"]=int(_Sd.get("w") or 0)+(1 if pnl>0 else 0)
        _Sd["pnl"]=round(float(_Sd.get("pnl") or 0)+float(pnl),4)
        _ps=float(st.get("cycle_total_stake") or 0)
        _pp=round(_ps*(1/0.51-1),4) if pnl>0 else -round(_ps,4)
        _P=st.setdefault("paper_stats",{}).setdefault(_lvk,{})
        _Pd=_P.setdefault(_sdk,{"n":0,"w":0,"pnl":0.0})
        _Pd["n"]=int(_Pd.get("n") or 0)+1
        _Pd["w"]=int(_Pd.get("w") or 0)+(1 if pnl>0 else 0)
        _Pd["pnl"]=round(float(_Pd.get("pnl") or 0)+_pp,4)
    except Exception:
        pass
    try:
        if pos.get("canClaim"):
            ok,_rr=try_redeem(p.get("tokenId"))
            log("redeem %s %s"%("已赎回" if ok else "失败(后台重试)",json.dumps(_rr,ensure_ascii=False)[:200]))
            _redeemed[0]=bool(ok)
            if ok:
                _bb2=baw("wallet","balance","--binanceChainId",CFG["chain"],"--json")
                if _bb2 and _bb2.get("success"):
                    for _x in _bb2.get("data") or []:
                        if _x.get("symbol")=="USDT":
                            _u=float(_x.get("balance") or 0)
                            log(f"赎回后余额以钱包为准: {_u:.4f}u（不叠加 claimable {_cl:.4f}u）")
    except Exception:
        pass
    try:
        _bk,_bkmode=lifecycle.resolve_bankroll(_u,_cl,_redeemed[0],st.get("bankroll"),pnl)
        st["bankroll"]=_bk
        log(f"结算记账 bankroll={_bk:.4f}u 口径={_bkmode}")
    except Exception:
        pass
    st["cycle_no"]=None; st["cycle_pnl"]=0.0; st["cycle_order_count"]=0; st["cycle_total_stake"]=0.0
    st["pending"]=None; save_state(st)
    notify_send(f"BTC 5m 成交结果 · {res} · {mode_name()}",body)
    hard_stop_check(st)

def settle(st):
    global SIGNAL_CLOSE_MS
    p=st.get("pending")
    try:
        if p and lifecycle.is_cross_asset(p,CFG.get("asset"),st):
            _pa=lifecycle.pending_asset(p,st,CFG.get("asset"))
            log(f"跨标的结算: 本轮 {_pa}，当前配置 {CFG.get('asset')}（按 {_pa} 结算，不串标）")
            rec.event(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,"cross_asset_settle",
                      cycle_no=st.get("cycle_no"),pending_asset=_pa,cfg_asset=CFG.get("asset"),
                      target_ot=p.get("target_ot"))
    except Exception:
        pass
    try: SIGNAL_CLOSE_MS=int(p.get("signal_ot") or 0)+TF_MS
    except Exception: pass
    if p and p.get("legs"):
        return settle_split(st,p)
    if not p: return
    oid=p["orderId"]; end=p["target_ot"]+TF_MS; token=p.get("tokenId")
    filled=False; last_status=None
    _t0=time.time()
    _iv=5.0
    while now_ms() < end + 15000:
        o=order_by_id(oid)
        if o:
            last_status=str(o.get("status","")).upper()
            if float(o.get("filledShareQty") or 0)>0:
                filled=True; break
            if last_status in ("CANCELLED","FAILED","EXPIRED"):
                break
        _el=time.time()-_t0
        _iv=5.0 if _el<30 else 15.0
        time.sleep(min(_iv,max(1.0,(end+15000-now_ms())/1000.0)))
    if not filled:
        for _ in range(5):
            o=order_by_id(oid)
            if o and float(o.get("filledShareQty") or 0)>0:
                filled=True; break
            time.sleep(3)
    if not filled:
        o=order_by_id(oid)
        fq=float((o or {}).get("filledShareQty") or 0)
        if fq>0:
            filled=True
        else:
            if o and str(o.get("status","")).upper() not in ("CANCELLED","FAILED","EXPIRED"):
                cancel_order(oid)
            # 首单未成交：不做顺延，直接取消本周期，等待新信号
            if int(st.get("step") or 0)==0:
                cyc_pnl=float(st.get("cycle_pnl") or 0)
                rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{
                    "cycle_no":st.get("cycle_no"),"start_time":rec.ts(st.get("cycle_start")),
                    "end_time":rec.ts(),"direction":p.get("side"),"result":"跳过",
                    "category":"SKIP","orders":st.get("cycle_order_count") or 0,
                    "max_stake":st.get("cycle_max_stake") or 0,
                    "total_stake":st.get("cycle_total_stake") or 0,
                    "pnl":0,"counted":False})
                st["skip_cycles"]=int(st.get("skip_cycles") or 0)+1
                st["cycle_count"]=int(st.get("cycle_count") or 0)+1
                notify_send("BTC 5m 首单跳过",
                            f"首单未成交/已撤单\n订单: {oid}\n挂单价: {p.get('price')}\n"
                            f"按规则：首单不设顺延，本周期取消，等待新信号\n"
                            f"累计: {st.get('cum_pnl',0):+.2f}u")
                reset_cycle(st,"首单未成交，周期跳过")
                return
            attempts=int(st.get("first_attempts") or 0)+1
            st["first_attempts"]=attempts
            max_attempts=1+int(CFG.get("retry_count",1))
            if attempts>=max_attempts:
                counted=bool(st.get("cycle_counted"))
                cyc_pnl=float(st.get("cycle_pnl") or 0)
                if counted: st["stop_cycles"]=int(st.get("stop_cycles") or 0)+1
                else: st["skip_cycles"]=int(st.get("skip_cycles") or 0)+1
                log(f"本档第{attempts}次未成交，周期结束")
                rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{
                    "cycle_no":st.get("cycle_no"),"start_time":rec.ts(st.get("cycle_start")),
                    "end_time":rec.ts(),"direction":p.get("side"),
                    "result":"LOSS" if counted else "ABORT",
                    "category":"LOSS" if counted else "ABORT",
                    "orders":st.get("cycle_order_count") or 0,
                    "max_stake":st.get("cycle_max_stake") or 0,
                    "total_stake":st.get("cycle_total_stake") or 0,
                    "pnl":cyc_pnl if counted else 0,"counted":counted})
                notify_send("BTC 5m 未成交",
                            f"本档第{attempts}次未成交/已撤单\n订单: {oid}\n挂单价: {p.get('price')}\n"
                            f"按规则：同一档位最多挂{max_attempts}次（顺延{max_attempts-1}次），本周期结束，等待新信号\n"
                            f"周期盈亏: {cyc_pnl:+.2f}u\n累计: {st.get('cum_pnl',0):+.2f}u")
                if counted:
                    st["loss_streak"]=int(st.get("loss_streak") or 0)+1
                reset_cycle(st,f"同一档位{max_attempts}次未成交，周期结束")
                hard_stop_check(st)
                return
            log(f"本档第{attempts}/{max_attempts}次未成交，保留本周期，下一轮再试")
            notify_send("BTC 5m 未成交",
                        f"本档第{attempts}/{max_attempts}次未成交/已撤单\n订单: {oid}\n挂单价: {p.get('price')}\n"
                        f"保留本周期；还可顺延{max_attempts-attempts}次\n"
                        f"本周期剩余订单限价改为 {CFG.get('carry_price')}\n"
                        f"累计: {st.get('cum_pnl',0):+.2f}u")
            st["pending"]=None
            st["limit"]=CFG["carry_price"]
            st["active"]=True
            save_state(st)
            return
    if filled and not p.get("fill_notified"):
        o=order_by_id(oid) or {}
        fq=float(o.get("filledShareQty") or 0)
        fu=float(o.get("filledUsdtAmount") or 0)
        avg=(fu/fq) if fq else float(p.get("price") or 0)
        mark_cycle_filled(st,p)
        cyc=int(st.get("cycle_no") or 0)
        step_no=int(p.get("step") or st.get("step") or 0)+1
        rec.event(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,"fill",cycle_no=cyc,order_no=step_no,
                  order_id=oid,price=avg,shares=fq,cost=fu)
        # 成交不单独发；等结算后合并成一条结果通知
        st["first_attempts"]=0
        p["fill_notified"]=True; save_state(st)
    # 即使之前已经标记成交，也用订单实际成交量校正本周期委托额，避免显示/统计用请求额
    try:
        _o=order_by_id(oid) or {}
        _fu=float(_o.get("filledUsdtAmount") or 0)
        _req=float(p.get("stake") or 0)
        if _fu>0 and abs(_fu-_req)>0.005:
            _diff=_fu-_req
            st["cycle_total_stake"]=round(float(st.get("cycle_total_stake") or 0)+_diff,4)
            st["cycle_max_stake"]=max(float(st.get("cycle_max_stake") or 0),_fu)
            p["stake"]=round(_fu,2)
            save_state(st)
            log(f"实际成交{_fu:.2f}u，修正委托额{_req:.2f}u→{_fu:.2f}u")
    except Exception:
        pass
    # 等轮次结束+结算（尽量快轮询，避免拖到下一轮）
    wait_ms=end+2000-now_ms()
    if wait_ms>0: time.sleep(wait_ms/1000)
    pos=None
    for i in range(20):
        pos=find_position(token)
        if pos: break
        time.sleep(1)
    if not pos:
        log("成交后找不到持仓结算数据, 暂停")
        notify_send("BTC 5m 需要人工检查", f"订单{oid}已成交但找不到position, 机器人暂停")
        st["paused"]=True; save_state(st); return
    result=str(pos.get("result") or "").upper()
    pnl=pos.get("unrealizedPnl")
    if pnl is None:
        try: pnl=float(pos.get("value") or 0)-float(pos.get("totalCost") or 0)
        except Exception: pnl=0.0
    pnl=float(pnl)
    # BAW 的部分结算返回 result/isWinner 为空；此时以实际盈亏方向判定，避免盈利单被判成输单
    if result in ("WIN","LOSS"):
        win=(result=="WIN")
    elif isinstance(pos.get("isWinner"), bool):
        win=bool(pos.get("isWinner"))
    elif abs(pnl)>1e-9:
        win=pnl>0
    else:
        win=bool(pos.get("canClaim"))
    cyc=int(st.get("cycle_no") or 0)
    order_no=int(p.get("step") or 0)+1
    st["cum_pnl"]+=pnl
    # 结算后先按已实现盈亏更新本地资金，BAW余额查询失败时也不会继续用旧仓位
    try:
        _bank=float(st.get("bankroll") or 0)
        if _bank>0: st["bankroll"]=round(_bank+pnl,8)
    except Exception:
        pass
    st["kelly_bets"]=int(st.get("kelly_bets") or 0)+1
    st["kelly_wins"]=int(st.get("kelly_wins") or 0)+1 if win else int(st.get("kelly_wins") or 0)
    st["kelly_losses"]=int(st.get("kelly_losses") or 0)+(0 if win else 1)
    try:
        _lvk=str(int(st.get("level") or 0))
        _sdk="up" if (p.get("side") or st.get("direction"))=="UP" else "down"
        _S=st.setdefault("stats",{}); _Lv=_S.setdefault(_lvk,{})
        _Sd=_Lv.setdefault(_sdk,{"n":0,"w":0,"pnl":0.0})
        _Sd["n"]=int(_Sd.get("n") or 0)+1
        _Sd["w"]=int(_Sd.get("w") or 0)+(1 if win else 0)
        _Sd["pnl"]=round(float(_Sd.get("pnl") or 0)+float(pnl),4)
        _ps=float(p.get("stake") or 0)
        _pp=round(_ps*(1/0.51-1),4) if win else -round(_ps,4)
        _P=st.setdefault("paper_stats",{}).setdefault(_lvk,{})
        _Pd=_P.setdefault(_sdk,{"n":0,"w":0,"pnl":0.0})
        _Pd["n"]=int(_Pd.get("n") or 0)+1
        _Pd["w"]=int(_Pd.get("w") or 0)+(1 if win else 0)
        _Pd["pnl"]=round(float(_Pd.get("pnl") or 0)+_pp,4)
    except Exception:
        pass
    st["eq_peak"]=max(float(st.get("eq_peak") or 0),float(st["cum_pnl"]))
    st["cycle_pnl"]=float(st.get("cycle_pnl") or 0)+pnl
    rec.event(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,"settle",cycle_no=cyc,order_no=order_no,
              order_id=oid,result=("WIN" if win else "LOSS"),pnl=pnl,shares=float(pos.get("shares") or 0),
              avg_price=float(pos.get("avgPrice") or 0))
    if win:
        st["stake"]=next_stake(st); st["active"]=False; st["direction"]=None; st["limit"]=CFG["price"]; res="赢"
        st["loss_streak"]=0
        st["win_cycles"]=int(st.get("win_cycles") or 0)+1
    else:
        st["stake"]=next_stake(st); st["active"]=False; st["direction"]=None; st["limit"]=CFG["price"]; res="输"
        st["loss_streak"]=int(st.get("loss_streak") or 0)+1
    st["first_attempts"]=0
    redeemed=""
    if pos.get("canClaim"):
        ok,rr=try_redeem(token)
        redeemed="已赎回" if ok else "赎回失败（已转后台重试）"
        if ok: remember_redeem([token])
        log(f"redeem {redeemed} {json.dumps(rr,ensure_ascii=False)[:300]}")
    st["pending"]=None; save_state(st)
    hard_stop_check(st)
    time.sleep(2)
    # 真实账户数据
    usdt=None; today_pnl=None; today_pct=None; claimable=0.0
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            fb=ex.submit(baw,"wallet","balance","--binanceChainId","56","--json")
            fp=ex.submit(baw,"prediction","position","list","--limit","5","--json")
            bal=fb.result(timeout=6)
            psr=fp.result(timeout=6)
        if bal and bal.get("success"):
            for x in bal.get("data") or []:
                if x.get("symbol")=="USDT": usdt=float(x.get("balance") or 0)
        if psr and psr.get("success"):
            sm=(psr.get("data") or {}).get("summary") or {}
            today_pnl=sm.get("todayRealizedPnl"); today_pct=sm.get("todayRealizedPnlPercent")
            try: claimable=float(sm.get("totalClaimableAmount") or 0)
            except Exception: claimable=0.0
    except Exception:
        pass
    avg=float(pos.get("avgPrice") or 0) or (float(pos.get("totalCost") or 0)/float(pos.get("shares") or 1))
    fq=float(pos.get("shares") or 0)
    body=(f"{mode_name()}\n{cycle_label(cyc,order_no)}\n订单: {oid}\n"
          f"成交价: {avg:.4f}\n成交份数: {fq:.2f}\n"
          f"本轮盈亏: {pnl:+.2f}u\n策略累计: {st['cum_pnl']:+.2f}u\n")
    if usdt is not None:
        # 本金在钱包，赢的份额要先赎回才进钱包；不把可领取金额算进来会低估权益、注额偏小
        equity=float(usdt)+float(claimable or 0)
        st["bankroll"]=equity
        st["stake"]=next_stake(st)
        save_state(st)
        if claimable>0:
            body+=f"钱包余额: {usdt:.2f} USDT（另有 {claimable:.2f}u 待领取，权益合计 {equity:.2f}u）\n"
        else:
            body+=f"钱包余额: {usdt:.2f} USDT\n"
    if usdt is None:
        body+=f"余额: {float(st.get('bankroll') or 0):.2f}u\n"
    if today_pnl is not None: body+=f"今日已实现: {float(today_pnl):+.2f}u ({float(today_pct or 0):+.1f}%)\n"
    body+=f"{redeemed}\n{sizing_note(st)}\n{trade_stats(st)}\n下一单: {st['stake']}u"
    log(f"{res} pnl={pnl:.2f} 策略累计={st['cum_pnl']:.2f} 钱包={usdt} {redeemed}")
    notify_send(f"BTC 5m 成交结果 · {res} · {mode_name()}", body)
    if res in ("赢","止损","输"):
        rec.cycle(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,{
            "cycle_no":cyc,"start_time":rec.ts(st.get("cycle_start")),"end_time":rec.ts(),
            "direction":p.get("side"),"result":res,
            "category":"WIN" if float(st.get("cycle_pnl") or 0)>0 else "LOSS",
            "orders":st.get("cycle_order_count") or 0,
            "max_stake":st.get("cycle_max_stake") or 0,
            "total_stake":st.get("cycle_total_stake") or 0,
            "pnl":st.get("cycle_pnl") or 0,"counted":True})
        st["cycle_no"]=None
        st["cycle_counted"]=False
        st["cycle_start"]=None
        st["cycle_pnl"]=0.0
        st["cycle_total_stake"]=0.0
        st["cycle_order_count"]=0
        st["cycle_max_stake"]=0.0
        save_state(st)

LOCK_F=os.path.join(WORKDIR,f"predict_live_bot{SUFFIX}.lock")
ORDER_LOCK_F=os.path.join(WORKDIR,f"order{SUFFIX}.lock")
_LOCKH=None
def acquire_instance_lock():
    """操作系统级文件锁：原子，两个实例不可能同时通过"""
    global _LOCKH
    try:
        import msvcrt
        _LOCKH=open(LOCK_F,"a+")
        msvcrt.locking(_LOCKH.fileno(), msvcrt.LK_NBLCK, 1)
        _LOCKH.seek(0); _LOCKH.truncate()
        _LOCKH.write(str(os.getpid())); _LOCKH.flush()
        return True
    except Exception:
        return False

def release_instance_lock():
    global _LOCKH
    try:
        if _LOCKH:
            _LOCKH.seek(0); _LOCKH.truncate(); _LOCKH.flush()
            _LOCKH.close()
    except Exception:
        pass
    _LOCKH=None

def acquire_order_lock():
    try:
        if os.path.exists(ORDER_LOCK_F):
            old=0
            try: old=int((open(ORDER_LOCK_F,encoding="utf-8").read() or "0").strip())
            except Exception: old=0
            if old and old!=os.getpid():
                try:
                    import psutil
                    if psutil.pid_exists(old):
                        return False
                except Exception:
                    pass
            try: os.remove(ORDER_LOCK_F)
            except Exception: pass
        fd=os.open(ORDER_LOCK_F,os.O_CREAT|os.O_EXCL|os.O_WRONLY)
        os.write(fd,str(os.getpid()).encode()); os.close(fd)
        return True
    except FileExistsError:
        return False
    except Exception as e:
        log("订单锁异常（Fail-Closed，拒绝下单）: "+str(e)[:120])
        return False

def release_order_lock():
    try:
        if os.path.exists(ORDER_LOCK_F) and int(open(ORDER_LOCK_F,encoding="utf-8").read().strip() or 0)==os.getpid():
            os.remove(ORDER_LOCK_F)
    except Exception:
        pass

def startup_reconcile(st):
    """启动对账：本地无 pending 但交易所有持仓/挂单 → 暂停开新单（Phase 2D）"""
    try:
        ongoing=[]
        r=baw("prediction","position","list","--limit","20","--json")
        if r and r.get("success"):
            for pos in ((r.get("data") or {}).get("positions") or []):
                if str(pos.get("positionStatus") or "").upper() in ("ONGOING","PENDING_CLAIM"):
                    ongoing.append(pos)
        open_orders=[]
        try:
            oo=baw("prediction","order","history","--limit","10","--json")
            for o in (((oo or {}).get("data") or {}).get("orders") or []):
                if str(o.get("status") or "").upper() in ("SUBMITTED","PARTIALLY_FILLED","NEW","OPEN"):
                    open_orders.append(o)
        except Exception:
            pass
        if (ongoing or open_orders) and not st.get("pending"):
            try: open(PAUSE_F,"a").close()
            except Exception: pass
            st["reconcile_alert"]={"ts":now_ms(),"ongoing":len(ongoing),"open_orders":len(open_orders)}
            save_state(st)
            notify_send("启动对账发现未托管持仓",
                        f"本地 pending 为空，但交易所仍有持仓/挂单\n"
                        f"持仓: {len(ongoing)} 个 · 挂单: {len(open_orders)} 个\n"
                        f"已自动暂停开新单，请人工核对后删除 PAUSE 文件")
            log("启动对账异常：已写 PAUSE 并暂停")
            return False
        # ── 余额对账：以真实「钱包 + 待领取」为准，纠正历史虚高（Phase 2D 补强）──
        try:
            _wu=None; _wc=0.0
            _wb=baw("wallet","balance","--binanceChainId",CFG["chain"],"--json")
            if _wb and _wb.get("success"):
                for _x in _wb.get("data") or []:
                    if _x.get("symbol")=="USDT": _wu=float(_x.get("balance") or 0)
            _wp=baw("prediction","position","list","--limit","5","--json")
            if _wp and _wp.get("success"):
                _sm=(_wp.get("data") or {}).get("summary") or {}
                _wc=float(_sm.get("totalClaimableAmount") or 0)
            if _wu is not None:
                _eq=_wu+_wc
                _old=float(st.get("bankroll") or 0)
                if abs(_eq-_old)>=0.01:
                    log(f"启动对账纠正 bankroll: {_old:.4f}u → {_eq:.4f}u（钱包 {_wu:.4f} + 待领 {_wc:.4f}）")
                st["bankroll"]=_eq
                # 高水位只升不降：真实亏损回撤绝不下调峰值，避免回撤止损被“重置”
                _pk=float(st.get("eq_peak_bal") or 0)
                if _eq>_pk+0.0001:
                    log(f"启动对账上调峰值: {_pk:.4f}u → {_eq:.4f}u")
                    st["eq_peak_bal"]=_eq
                _dsb=float(st.get("day_start_bank") or 0)
                _dl=float(CFG.get("daily_loss_limit_pct") or 0)
                if _dsb>0 and _dl>0 and (_dsb-_eq)/_dsb*100.0>=_dl*0.8:
                    _today=datetime.now(TZ).strftime("%Y-%m-%d")
                    _tp=0.0
                    try:
                        import csv as _csv
                        for _r in _csv.DictReader(open(os.path.join(WORKDIR,f"live_cycles_{ACCOUNT_ID}.csv"),encoding="utf-8-sig")):
                            if str(_r.get("date") or "").startswith(_today):
                                _tp+=float(_r.get("pnl") or 0)
                    except Exception:
                        _tp=0.0
                    _implied=_eq-_tp
                    if _dsb-_implied>0.5:
                        log(f"启动对账纠正日基准: {_dsb:.4f}u → {_implied:.4f}u（按今日已实现盈亏 {_tp:+.4f}u）")
                        st["day_start_bank"]=_implied
                save_state(st)
        except Exception as _e:
            log("启动余额对账异常: "+str(_e)[:120])

        log("启动对账通过：本地与交易所一致")
        return True
    except Exception as e:
        log("启动对账异常（Fail-Closed，暂停）: "+str(e)[:120])
        try: open(PAUSE_F,"a").close()
        except Exception: pass
        return False

def main():
    if not acquire_instance_lock():
        print("已有同账户同周期实例在运行，退出")
        return
    atexit.register(release_instance_lock)
    if "--once" in sys.argv:
        bars=klines(80); closed=[b for b in bars if b["ct"]<=now_ms()]
        last=closed[-1]; d=streak(closed)
        log(f"最近K线 {fmt(last['ot'])} 信号={d or '无'} 状态={load_state()}")
        return
    load_cfg()
    load_fracs()
    st=load_state()
    init_cycle_stats(st)
    sync_base(st)
    sync_asset(st)
    sync_profit_boost(st)
    sync_bankroll(st)
    if CFG.get("sizing_mode","kelly")=="kelly":
        st["stake"]=next_stake(st)
    save_state(st)
    beat(st,"start")
    try:
        startup_reconcile(st)
    except Exception as _e:
        log("启动对账异常: "+str(_e)[:100])
    log(f"live bot启动 mode=凯利 stake={st['stake']} 累计={st['cum_pnl']} 信号{CFG['min_streak']}连 凯利p={CFG['kelly_p']} 分数={CFG['kelly_frac']} 限价{CFG['price']}/{CFG['carry_price']}")
    while True:
        if os.path.exists(STOP_F):
            st=load_state()
            if st.get("pending"):
                log("STOP: 先结算当前持仓")
                settle(st)
            log("STOP文件存在, 退出"); return
        load_cfg()
        st=load_state()
        sync_base(st)
        sync_asset(st)
        sync_profit_boost(st)
        hard_stop_check(st)
        if os.path.exists(CYCLE_STOP_F):
            st=load_state()
            log("收到控制面板：终止本周期")
            try:
                rec.event(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,"cycle_stop",
                          cycle_no=st.get("cycle_no"),cycle_pnl=st.get("cycle_pnl"),
                          cum_pnl=st.get("cum_pnl"))
            except Exception:
                pass
            record_reset(st,"控制面板终止本周期","ABORT")
            reset_cycle(st,"控制面板终止本周期")
            try: os.remove(CYCLE_STOP_F)
            except Exception: pass
            notify_send("BTC 5m 周期终止",
                        f"已按控制面板指令终止当前周期\n累计: {st.get('cum_pnl',0):+.2f}u\n等待新信号")
            continue
        if os.path.exists(PAUSE_F):
            st=load_state()
            if st.get("pending"):
                log("PAUSED: 继续处理当前持仓")
                settle(st)
            else:
                log("PAUSED: 暂停开新单")
            beat(st,"paused")
            time.sleep(10)
            continue
        nxt=(now_ms()//TF_MS+1)*TF_MS+500
        warm_done=False
        while now_ms()<nxt:
            if os.path.exists(STOP_F) or os.path.exists(PAUSE_F) or os.path.exists(CYCLE_STOP_F): break
            if (not warm_done) and now_ms()>=nxt-9000:
                warm_done=True
                def _warm():
                    try:
                        baw("prediction","market","list","--l1Category","crypto",
                            "--l2Category","up-down","--limit","100","--json")
                    except Exception:
                        pass
                threading.Thread(target=_warm,daemon=True).start()
            time.sleep(0.2)
        if os.path.exists(STOP_F) or os.path.exists(PAUSE_F) or os.path.exists(CYCLE_STOP_F):
            continue
        # 先重载配置与标的，再按当前标的拉 K 线与当期市场（修复切标的滞后一周期）
        load_cfg()
        st=load_state()
        sync_asset(st)
        target=(now_ms()//TF_MS)*TF_MS
        m_pre=None
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
            fm=ex.submit(market,target)
            bars=klines(80)
            try:
                m_pre=fm.result(timeout=6)
            except Exception:
                m_pre=None
        if not bars: continue
        closed=[b for b in bars if b["ct"]<=now_ms()]
        if len(closed)<5: continue
        # 数据新鲜度守卫：最后一根已收盘 K 线必须在 2 个周期内，避免用陈旧数据下单
        if (now_ms()-int(closed[-1]["ct"])) > 2*TF_MS:
            log(f"K线数据过期（最后一根 {fmt(closed[-1]['ct'])}），跳过本轮")
            continue
        last=closed[-1]; load_cfg(); load_p_table(); load_levels(); load_sides(); load_fracs(); st=load_state(); sync_base(st); sync_asset(st)
        if not st.get("active") and not st.get("pending"):
            _now=now_ms()
            if _now-int(st.get("last_bank_sync") or 0)>=60000:
                if sync_bankroll(st):
                    st["last_bank_sync"]=_now
                    save_state(st)
        if not st.get("active"):
            st["limit"]=CFG["price"]
        want=next_stake(st)
        if abs(float(st.get("stake") or 0)-want)>1e-9:
            st["stake"]=want; save_state(st)
        beat(st)
        six_active,six_info=six_streak(closed)
        update_six_block(st,six_active,six_info)
        st=load_state()
        if st.get("paused"):
            log("paused, 停止交易"); continue
        if st.get("pending"):
            settle(st)
            st=load_state()
            if st.get("pending") or st.get("paused"):
                continue
        cu=int(st.get("stop_cooldown_until") or 0)
        if cu and not st.get("active") and not st.get("pending"):
            if now_ms()<cu:
                log("止损冷却中，跳过本次信号")
                continue
            st["stop_cooldown_until"]=0
            save_state(st)
        sync_profit_boost(st)
        d,L_cur=streak_run(closed)
        try: rec.set_level(int(L_cur))
        except Exception: pass
        st.setdefault("active",False)
        if st.get("active"):
            if not st.get("cycle_no"):
                st["cycle_no"]=int(st.get("cycle_count") or 0)+1
                st["cycle_counted"]=False
                st["cycle_start"]=now_ms()
                st["cycle_pnl"]=0.0; st["cycle_total_stake"]=0.0
                st["cycle_order_count"]=0; st["cycle_max_stake"]=0.0
                st["first_attempts"]=0
            if not st.get("cycle_start"):
                st["cycle_start"]=now_ms()
            save_state(st)
            if not place(st,last,st["direction"],st["stake"],m_pre):
                if int(st.get("step") or 0)==0:
                    st=load_state(); record_reset(st,"首单下单失败，周期结束","SKIP"); reset_cycle(st,"首单下单失败，周期结束")
                    notify_send("BTC 5m 未成交","首单下单失败，按规则本周期结束，等待新信号")
                else:
                    log("下单失败，保留当前档位，下一轮顺延重试")
        elif d:
            st["level"]=int(L_cur)
            try: rec.set_level(int(L_cur))
            except Exception: pass
            _pv=pick_p(L_cur,d)
            if _pv is None:
                _ok,_why=p_table_state()
                log(f"L={L_cur} 胜率表不可用({_why})，跳过")
                _ot=int(last["ot"])
                if st.get("last_ptable_alert_ot")!=_ot:
                    st["last_ptable_alert_ot"]=_ot
                    try: save_state(st)
                    except Exception: pass
                    notify_send("BTC 5m 胜率表缺失",
                        f"标的: {CFG['asset']}  档位: L={L_cur} {d}\n原因: {_why}\n"
                        f"本轮已跳过，未下单\n请检查 kelly_p_table_{CFG['asset']}{TF_FILE}.json")
                continue
            st["kelly_p"]=_pv
            st["kelly_frac"]=pick_frac(L_cur,d)
            if not level_enabled(L_cur):
                log(f"L={L_cur} 已手动关闭，跳过")
                continue
            if not side_enabled(L_cur,d):
                log(f"L={L_cur} {d}方向已关闭，跳过")
                continue
            _p=float(st["kelly_p"]); _calc=float(CFG.get("kelly_calc_price") or 0.51); _edge=_p-_calc
            st["kelly_calc_price"]=_calc
            if _edge < float(CFG.get("kelly_min_edge") or 0.005):
                log(f"L={L_cur} p={_p:.4f} edge={_edge:+.4f} 低于阈值，跳过")
                continue
            if CFG.get("counter_trend_only",True):
                _cl=[b["c"] for b in closed[-48:]]
                if len(_cl)>=24:
                    _k=2.0/25.0; _ema=_cl[0]
                    for _x in _cl[1:]: _ema=_ema*(1-_k)+_x*_k
                    _up=closed[-1]["c"]>_ema
                    _ok=(d=="DOWN") if _up else (d=="UP")
                    if not _ok:
                        _ot=int(last["ot"])
                        if st.get("last_trend_skip_ot")!=_ot:
                            st["last_trend_skip_ot"]=_ot
                            st["trend_skip_total"]=int(st.get("trend_skip_total") or 0)+1
                            _today=datetime.now(TZ).strftime("%Y-%m-%d")
                            if st.get("trend_skip_date")!=_today:
                                st["trend_skip_date"]=_today; st["trend_skip_today"]=0
                            st["trend_skip_today"]=int(st.get("trend_skip_today") or 0)+1
                            save_state(st)
                            try:
                                with open(os.path.join(WORKDIR,f"trend_skips{SUFFIX}.jsonl"),"a",encoding="utf-8") as _f:
                                    _f.write(json.dumps({"ts":now_ms(),"signal":fmt(_ot),"L":int(L_cur),
                                                         "side":d,"price":float(closed[-1]["c"]),
                                                         "ema24":round(float(_ema),2),
                                                         "trend":"涨" if _up else "跌"},ensure_ascii=False)+"\n")
                            except Exception: pass
                        log(f"L={L_cur} 顺EMA24({'涨' if _up else '跌'}) 跳过 今日{st.get('trend_skip_today')}次")
                        continue
            if CFG.get("audit_only"):
                shadow_order(st,last,d,m_pre)
                continue
            st["active"]=True; st["direction"]=d; st["step"]=0; st["stake"]=next_stake(st); st["base_stake"]=BASE_STAKE; st["asset"]=CFG["asset"]; st["limit"]=CFG["price"]
            st["cycle_no"]=int(st.get("cycle_count") or 0)+1
            st["cycle_counted"]=False
            st["cycle_start"]=now_ms()
            st["cycle_pnl"]=0.0; st["cycle_total_stake"]=0.0
            st["cycle_order_count"]=0; st["cycle_max_stake"]=0.0
            st["first_attempts"]=0
            save_state(st)
            rec.event(ACCOUNT_ID,ACCOUNT_NUM,ACCOUNT_NAME,"cycle_start",cycle_no=st["cycle_no"],direction=d,signal_time=fmt(last["ot"]))
            if not place(st,last,d,st["stake"],m_pre):
                if int(st.get("step") or 0)==0:
                    st=load_state(); record_reset(st,"首单下单失败，周期结束","SKIP"); reset_cycle(st,"首单下单失败，周期结束")
                    notify_send("BTC 5m 未成交","首单下单失败，按规则本周期结束，等待新信号")
                else:
                    log("下单失败，保留当前档位，下一轮顺延重试")
        else:
            log(f"{fmt(last['ot'])} 无信号")

if __name__=="__main__": main()
