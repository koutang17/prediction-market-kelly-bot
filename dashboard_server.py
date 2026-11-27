#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BTC 5m 双账户实时看板：http://127.0.0.1:8600"""
import json, os, sys, subprocess, threading, time, base64, hmac, secrets, urllib.request
from datetime import datetime, timezone, timedelta
from urllib.parse import urlparse, parse_qs
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from notify import send as notify_send
try:
    import botctl as _bc
except Exception:
    _bc=None

NODE=os.getenv("NODE_EXE", "node")
BOOT=os.getenv("PROXY_BOOTSTRAP", "proxy/proxy-bootstrap.mjs")
A_JS=os.getenv("BAW_JS", "")
B_JS=os.getenv("BAW_JS_B", "")
WORK=os.getenv("BOT_BASE_DIR", ".")
PORT=8600
REFRESH=12
SLOW_REFRESH=60
ACCOUNT_STAGGER=6
SLOW_CACHE={}
AUTH_USER=os.environ.get("DASH_USER","admin")
AUTH_PASS=os.environ.get("DASH_PASS","")
AUTH_VIEW_PASS=os.environ.get("DASH_VIEW_PASS","")
AUTH_TOKEN=os.environ.get("DASH_TOKEN","")
SESSIONS={}
SESS_LOCK=threading.Lock()
LOGIN_FAILS={}
SESSION_COOKIE="dash_session"

ACCOUNTS=[
 {"id":"A","label":"账户A","js":A_JS,"env":{},"state":os.path.join(WORK,"predict_live_state.json"),"base":1.0},
 {"id":"B","label":"账户B","js":B_JS,"env":{"USERPROFILE":os.getenv("BAW_HOME_B", ""),"BAW_HOME":os.getenv("BAW_HOME_B", ""),"BINANCE_BAW_DIR":os.getenv("BAW_HOME_B", ""),"BAW_JS":B_JS},"state":os.path.join(WORK,"predict_live_state_B.json"),"base":1.0},
]
ACCOUNT_MODES_F=os.path.join(WORK,"account_modes.json")
def read_account_modes():
    try:
        d=json.load(open(ACCOUNT_MODES_F,encoding="utf-8"))
    except Exception:
        d={}
    out={}
    for a in ACCOUNTS:
        m=str(d.get(a["id"]) or "none").lower()
        out[a["id"]]=m if m in ("martingale","kelly","none") else "none"
    return out
def atomic_write_json(path, data, indent=2):
    """原子写 JSON：临时文件 + flush + fsync + os.replace（Windows 同盘原子替换）"""
    import tempfile
    d=os.path.dirname(os.path.abspath(path)) or "."
    fd,tmp=tempfile.mkstemp(prefix=".tmp_",suffix=".json",dir=d)
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as f:
            json.dump(data,f,ensure_ascii=False,indent=indent)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp,path)
    finally:
        try:
            if os.path.exists(tmp): os.remove(tmp)
        except Exception:
            pass

def merge_config(raw_disk, computed):
    """以磁盘原始配置为底、增量覆盖：保留前端未提交的新字段（如 audit_only）"""
    out = dict(raw_disk or {})
    out.update(computed or {})
    return out


def write_account_modes(d):
    atomic_write_json(ACCOUNT_MODES_F,d,indent=1)
def account_mode(acc):
    return read_account_modes().get(acc["id"],"none")
def mode_suffix(mode):
    return "_kelly" if mode=="kelly" else ""

ACCOUNT_TIMEFRAMES_F=os.path.join(WORK,"account_timeframes.json")
def read_account_timeframes():
    try:
        d=json.load(open(ACCOUNT_TIMEFRAMES_F,encoding="utf-8"))
    except Exception:
        d={}
    out={}
    for a in ACCOUNTS:
        tf=str(d.get(a["id"]) or "5m").lower()
        out[a["id"]]="15m" if tf in ("15m","15min","15") else "5m"
    return out
def write_account_timeframes(d):
    atomic_write_json(ACCOUNT_TIMEFRAMES_F,d,indent=1)
def account_timeframe(acc):
    return read_account_timeframes().get(acc["id"],"5m")
def tf_suffix(tf):
    return "_15m" if tf=="15m" else ""

LOGIN_NOTIFY_F=os.path.join(WORK,"login_notify.json")
def read_login_notify():
    try:
        d=json.load(open(LOGIN_NOTIFY_F,encoding="utf-8"))
    except Exception:
        d={}
    out={}
    for a in ACCOUNTS:
        out[a["id"]]=bool(d.get(a["id"], a["id"]=="A"))
    return out
def write_login_notify(d):
    atomic_write_json(LOGIN_NOTIFY_F,d,indent=1)

def read_login_health(acc):
    try:
        return json.load(open(os.path.join(WORK,f"account_health_{acc['id']}.json"),encoding="utf-8"))
    except Exception:
        return {"state":"UNKNOWN","ts":0}

def fresh_login_health(acc):
    """只返回 10 分钟内的健康快照；陈旧文件按无数据处理，避免长期显示“网络异常”。"""
    h=read_login_health(acc)
    try:
        if time.time()-float(h.get("ts") or 0) > 600:
            return {}
    except Exception:
        return {}
    return h

def health_status(acc,default):
    h=read_login_health(acc); s=str(h.get("state") or "").upper()
    # 健康文件超过 10 分钟视为过期：不要用陈旧的 NETWORK/AUTH 覆盖实时状态
    try:
        if time.time()-float(h.get("ts") or 0) > 600:
            return default
    except Exception:
        return default
    if s=="AUTH": return "AUTH"
    if s=="NETWORK": return "NETWORK"
    return default

CACHE={"ts":0,"accounts":[],"stale":False,"market":None,"market_eth":None}
LOCK=threading.Lock()
MARKET_CACHE={}

def market_snapshot(symbol="BTCUSDT", tf="5m"):
    now=int(time.time()*1000)
    step=900000 if str(tf).lower()=="15m" else 300000
    interval="15m" if step==900000 else "5m"
    key=symbol+":"+interval
    _c=MARKET_CACHE.get(key) or {}
    if _c.get("data") and now-_c.get("ts",0)<8000:
        return _c["data"]
    try:
        url="https://data-api.binance.vision/api/v3/klines?symbol="+symbol+"&interval="+interval+"&limit=20"
        with urllib.request.urlopen(url,timeout=5) as r:
            arr=json.loads(r.read().decode("utf-8"))
        bars=[{"ot":int(x[0]),"o":float(x[1]),"c":float(x[4]),"ct":int(x[6])} for x in arr]
        closed=[b for b in bars if b["ct"]<=now]
        if not closed:
            return _c.get("data")
        last=closed[-1]
        last=closed[-1]
        direction="UP" if last["c"]>last["o"] else ("DOWN" if last["c"]<last["o"] else None)
        streak=0
        if direction:
            for b in reversed(closed):
                d="UP" if b["c"]>b["o"] else ("DOWN" if b["c"]<b["o"] else None)
                if d==direction: streak+=1
                else: break
        nxt=(now//step+1)*step
        data={"price":last["c"],"last_ot":last["ot"],"streak":streak,"dir":direction,
              "next_ts":nxt,"ts":now,
              "signal_3":("DOWN" if direction=="UP" and streak>=3 else ("UP" if direction=="DOWN" and streak>=3 else None))}
        MARKET_CACHE[key]={"ts":now,"data":data}
        return data
    except Exception:
        return _c.get("data")

def login_page(error=""):
    try:
        t=open(os.path.join(WORK,"login.html"),encoding="utf-8").read()
    except Exception:
        t="<h1>Login</h1><form method=post action=/login><input name=password type=password><button>Login</button></form>"
    return t.replace("{{ERROR}}",error)

def login_allowed(ip):
    now=time.time()
    arr=[x for x in LOGIN_FAILS.get(ip,[]) if now-x<300]
    LOGIN_FAILS[ip]=arr
    return len(arr)<5

def add_login_fail(ip):
    LOGIN_FAILS.setdefault(ip,[]).append(time.time())

def baw(js,args,env=None,timeout=15):
    e=os.environ.copy()
    e["NODE_COMPILE_CACHE"]=os.path.join(WORK,"node_cache")
    if env: e.update(env)
    try:
        r=subprocess.run([NODE,"--import",BOOT,js]+args,capture_output=True,text=True,timeout=timeout,env=e,
                         creationflags=subprocess.CREATE_NO_WINDOW)
        t=(r.stdout or "").strip(); i=t.find("{")
        return json.loads(t[i:]) if i>=0 else None
    except Exception:
        return None

def read_state(path,base):
    try:
        with open(path,encoding="utf-8") as f: return json.load(f)
    except Exception:
        return {"step":0,"stake":base,"cum_pnl":0.0,"active":False,"direction":None,"pending":None}

def as_float(x):
    try: return float(x or 0)
    except Exception: return 0.0

def flag(acc,name):
    suffix="" if acc["id"]=="A" else "_"+acc["id"]
    suffix+=mode_suffix(account_mode(acc))+tf_suffix(account_timeframe(acc))
    return os.path.join(WORK,f"{name}{suffix}")

def state_pending(acc):
    st=read_state(acc_state(acc),acc["base"])
    return bool(st.get("pending"))

MODE_CACHE={"ts":0,"data":None}
def detect_mode():
    now=time.time()
    if MODE_CACHE["data"] and now-MODE_CACHE["ts"]<15:
        return MODE_CACHE["data"]
    try:
        pl=_bc.procs() if _bc else []
    except Exception:
        pl=[]
    modes=sorted(set(x["mode"] for x in pl if x.get("mode") in ("kelly","martingale")))
    pids=[x.get("pid") for x in pl]
    if not modes:
        d={"mode":"none","pids":pids,"detail":"没有运行中的机器人"}
    elif len(modes)>1:
        d={"mode":"mixed","pids":pids,"detail":"两个模式同时在跑，必须停掉一个"}
    else:
        d={"mode":modes[0],"pids":pids,"detail":"PID "+",".join(str(p) for p in pids)}
    MODE_CACHE["ts"]=now; MODE_CACHE["data"]=d
    return d

BOT_PATH=os.path.join(WORK,"predict_live_bot.py")
SERVICE_NAMES={"A":"BTC5mBotA","B":"BTC5mBotB"}

def service_exists(name):
    try:
        return subprocess.run(["sc.exe","query",name],capture_output=True,text=True,timeout=10,
                              creationflags=subprocess.CREATE_NO_WINDOW).returncode==0
    except Exception:
        return False

def service_start(name):
    try:
        r=subprocess.run(["sc.exe","start",name],capture_output=True,text=True,timeout=20,
                         creationflags=subprocess.CREATE_NO_WINDOW)
        return r.returncode in (0,1056)
    except Exception:
        return False

def heartbeat_age(acc):
    try:
        d=json.load(open(os.path.join(WORK,f"heartbeat_{acc['id']}{tf_suffix(account_timeframe(acc))}.json"),encoding="utf-8"))
        return (time.time()*1000-float(d.get("ts") or 0))/1000
    except Exception:
        return 99999

def stop_account_bot(acc):
    # 先按 heartbeat 里的 PID 停止，再兜底按 --account-id 查找
    try:
        hb=json.load(open(os.path.join(WORK,f"heartbeat_{acc['id']}{tf_suffix(account_timeframe(acc))}.json"),encoding="utf-8"))
        pid=int(hb.get("pid") or 0)
        if pid:
            subprocess.run(["taskkill","/PID",str(pid),"/F"],capture_output=True,
                           creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
    except Exception:
        pass
    try:
        cmd=("Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^python' -and $_.CommandLine -match 'predict_live_bot' -and $_.CommandLine -match '--account-id %s' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }" % acc["id"])
        subprocess.run(["powershell","-NoProfile","-Command",cmd],capture_output=True,
                       creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
    except Exception:
        pass
    try:
        os.remove(os.path.join(WORK,f"heartbeat_{acc['id']}{tf_suffix(account_timeframe(acc))}.json"))
    except Exception:
        pass

def bot_pids(acc):
    """真实进程查一遍（不信心跳）：返回该账户正在跑的下单进程 PID 列表。"""
    try:
        cmd=("Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^python' -and "
             "$_.CommandLine -match 'predict_live_bot' -and $_.CommandLine -match '--account-id %s' } | "
             "ForEach-Object { $_.ProcessId }" % acc["id"])
        r=subprocess.run(["powershell","-NoProfile","-Command",cmd],capture_output=True,text=True,timeout=20,
                         creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
        return [int(x) for x in (r.stdout or "").split() if x.strip().isdigit()]
    except Exception:
        return []


def start_bot(acc):
    mode=account_mode(acc)
    if mode=="none":
        return False,"账户策略已关闭"
    script="predict_live_bot_kelly.py" if mode=="kelly" else "predict_live_bot.py"
    stopped=os.path.exists(flag(acc,"STOP"))
    # 2026-11-17: 先看真实进程。心跳只在周期边界写（900s），拿 600s 心跳当判据会有 5 分钟盲区，
    # 盲区里点“启动”会拉起第二个进程，它抢实例锁失败后立刻退出 —— 表现为“启动没反应/连续失败”。
    pids=bot_pids(acc)
    if pids:
        return False,"已在运行(PID "+",".join(str(x) for x in pids)+")"
    if not stopped and heartbeat_age(acc)<600:
        return False,"已在运行"
    for nm in ("STOP","PAUSE"):
        try:
            p=flag(acc,nm)
            if os.path.exists(p): os.remove(p)
        except Exception: pass
    env=os.environ.copy(); env.update(acc.get("env") or {})
    env["ACCOUNT_ID"]=acc["id"]; env["BASE_STAKE"]="1"
    flags=0
    if os.name=="nt":
        flags=getattr(subprocess,"CREATE_NO_WINDOW",0)|getattr(subprocess,"DETACHED_PROCESS",0)
    try:
        subprocess.Popen([sys.executable,"-u",os.path.join(WORK,script),"--account-id",acc["id"],"--timeframe",account_timeframe(acc)],
                         cwd=WORK,env=env,creationflags=flags)
        return True,"已启动 "+mode
    except Exception as e:
        return False,str(e)[:120]

def set_account_strategy(acc,mode):
    cur=account_mode(acc)
    if mode not in ("none","martingale","kelly"):
        return False,"bad mode"
    if cur==mode:
        return True,"未变化"
    st=read_state(acc_state(acc),acc["base"])
    if st.get("active") or st.get("pending"):
        return False,"有持仓/挂单，不能切换"
    stop_account_bot(acc)
    time.sleep(1)
    modes=read_account_modes(); modes[acc["id"]]=mode; write_account_modes(modes)
    if mode=="none":
        command_log("account-mode %s=none"%acc["id"])
        return True,"已停止"
    ok,msg=start_bot(acc)
    command_log("account-mode %s=%s %s"%(acc["id"],mode,msg))
    return ok,msg

def set_account_timeframe(acc,tf):
    tf="15m" if str(tf).lower() in ("15m","15min","15") else "5m"
    cur=account_timeframe(acc)
    if cur==tf:
        return True,"未变化"
    st=read_state(acc_state(acc),acc["base"])
    if st.get("active") or st.get("pending"):
        return False,"有持仓/挂单，不能切换周期"
    stop_account_bot(acc)
    time.sleep(1)
    tfs=read_account_timeframes(); tfs[acc["id"]]=tf; write_account_timeframes(tfs)
    if account_mode(acc)=="none":
        command_log("account-timeframe %s=%s"%(acc["id"],tf))
        return True,"已切换周期，策略停止"
    ok,msg=start_bot(acc)
    command_log("account-timeframe %s=%s %s"%(acc["id"],tf,msg))
    return ok,msg

def notify_change(acc,status,detail):
    cfg=read_config(acc)
    try:
        notify_send(f"[#{cfg['number']} {cfg['name']}] 控制面板操作",
                    f"状态: {status}\n{detail}")
    except Exception:
        pass

def read_watchdog():
    try:
        return json.load(open(os.path.join(WORK,"watchdog_status.json"),encoding="utf-8"))
    except Exception:
        return {"ok":False,"time":"","checks":[],"issues":["守护程序尚无状态"]}

KELLY_START="2026-11-10 03:10:00"

def kelly_fill_stats():
    import csv
    orders=[];cycles=[];fills=[]
    for acct in ("A","B"):
        p=os.path.join(WORK,f"live_orders_{acct}.csv")
        if os.path.exists(p):
            try:
                for row in csv.DictReader(open(p,encoding="utf-8-sig")):
                    if (row.get("order_time") or "")<KELLY_START: continue
                    try: lim=float(row.get("limit_price") or 0)
                    except Exception: lim=0
                    orders.append(row)
            except Exception: pass
        p=os.path.join(WORK,f"live_cycles_{acct}.csv")
        if os.path.exists(p):
            try:
                for row in csv.DictReader(open(p,encoding="utf-8-sig")):
                    if (row.get("start_time") or "")<KELLY_START: continue
                    cycles.append(row)
            except Exception: pass
        p=os.path.join(WORK,f"live_events_{acct}.jsonl")
        if os.path.exists(p):
            try:
                for line in open(p,encoding="utf-8"):
                    try: d=json.loads(line)
                    except Exception: continue
                    if d.get("event")!="fill": continue
                    if (d.get("time") or "")<KELLY_START: continue
                    fills.append(d)
            except Exception: pass
    n_ord=len(orders); n_fill=len(fills)
    win=sum(1 for c in cycles if c.get("category")=="WIN")
    loss=sum(1 for c in cycles if c.get("category")=="LOSS")
    skip=sum(1 for c in cycles if c.get("category")=="SKIP")
    asks=[float(o["ask"]) for o in orders if o.get("ask") not in (None,"")]
    prices=[float(f["price"]) for f in fills if f.get("price") is not None]
    return {"orders":n_ord,"fills":n_fill,"win":win,"loss":loss,"skip":skip,
            "fill_rate":(round(100.0*n_fill/n_ord,1) if n_ord else None),
            "avg_ask":(round(sum(asks)/len(asks),4) if asks else None),
            "avg_fill":(round(sum(prices)/len(prices),4) if prices else None),
            "since":KELLY_START}

def tf_sfx(tf):
    return "_15m" if str(tf).lower()=="15m" else ""

def _lv_path(tf): return os.path.join(WORK,"kelly_levels%s.json"%tf_sfx(tf))
def _fr_path(tf): return os.path.join(WORK,"kelly_fracs%s.json"%tf_sfx(tf))

def read_levels(tf="5m"):
    try: return json.load(open(_lv_path(tf),encoding="utf-8"))
    except Exception: return {}

def write_levels(d,tf="5m"):
    atomic_write_json(_lv_path(tf),d,indent=1)

def read_fracs(tf="5m"):
    try: return json.load(open(_fr_path(tf),encoding="utf-8"))
    except Exception: return {}

def frac_side(fr,k,side):
    v=fr.get(k)
    if isinstance(v,dict): return float(v.get(side,v.get("down",0.3)))
    return float(v) if v is not None else 0.3

def write_fracs(d,tf="5m"):
    atomic_write_json(_fr_path(tf),d,indent=1)

def _sd_path(tf): return os.path.join(WORK,"kelly_sides%s.json"%tf_sfx(tf))
def read_sides(tf="5m"):
    try: return json.load(open(_sd_path(tf),encoding="utf-8"))
    except Exception: return {}
def write_sides(d,tf="5m"):
    atomic_write_json(_sd_path(tf),d,indent=1)

TZ=timezone(timedelta(hours=8))
def p_table_file(tf="5m", asset=None):
    """按标的解析胜率表文件；ETH 缺表时返回 None（绝不回退到 BTC 表）"""
    a=str(asset or "").upper()
    if a not in ("BTC","ETH"):
        try:
            a=str((read_config(ACCOUNTS[0]).get("asset") or "BTC")).upper()
        except Exception:
            a="BTC"
    p=os.path.join(WORK,"kelly_p_table_%s%s.json"%(a,tf_sfx(tf)))
    if os.path.exists(p): return p
    if a=="BTC":
        legacy=os.path.join(WORK,"kelly_p_table%s.json"%tf_sfx(tf))
        if os.path.exists(legacy): return legacy
    return None

def asset_of(acc=None):
    try:
        return str((read_config(acc or ACCOUNTS[0]).get("asset") or "BTC")).upper()
    except Exception:
        return "BTC"

def p_update_meta(tf="5m", asset=None):
    try:
        p=p_table_file(tf, asset)
        if not p: raise FileNotFoundError("kelly_p_table 缺失")
        d=json.load(open(p,encoding="utf-8"))
        raw=str(d.get("updated_at") or "")
        try:
            dt=datetime.fromisoformat(raw)
        except Exception:
            dt=datetime.fromtimestamp(os.path.getmtime(p),TZ)
        if dt.tzinfo is None: dt=dt.replace(tzinfo=TZ)
        dt=dt.astimezone(TZ)
        return {"updated_at":dt.strftime("%Y-%m-%d %H:%M:%S"),
                "fresh_today":dt.date()==datetime.now(TZ).date(),
                "age_hours":round((datetime.now(TZ)-dt).total_seconds()/3600,1),
                "asset":str(d.get("asset") or asset_of()).upper()}
    except Exception as e:
        return {"updated_at":"","fresh_today":False,"age_hours":None,"error":str(e)[:80]}

def read_regime():
    try: return json.load(open(os.path.join(WORK,"regime_status.json"),encoding="utf-8"))
    except Exception: return {}

def p_levels(tf="5m", asset=None):
    try:
        _pf=p_table_file(tf, asset)
        if not _pf: raise FileNotFoundError("kelly_p_table 缺失")
        d=json.load(open(_pf,encoding="utf-8"))
        lv=read_levels(tf); fr=read_fracs(tf); sd=read_sides(tf)
        out=[{"L":int(k),"n":v.get("n"),"p":v.get("p"),"trade":bool(v.get("trade")),
              "enabled":bool(lv.get(k,True)),"frac":frac_side(fr,k,"down"),
              "frac_up":frac_side(fr,k,"up"),"frac_down":frac_side(fr,k,"down"),
              "n14":v.get("n14"),"p14":v.get("p14"),"n90":v.get("n90"),"p90":v.get("p90"),
              "p_up":v.get("p_up"),"p_down":v.get("p_down"),
              "n_up":v.get("n_up"),"n_down":v.get("n_down"),
              "n14_up":v.get("n14_up"),"n14_down":v.get("n14_down"),
              "p14_up":v.get("p14_up"),"p90_up":v.get("p90_up"),
              "p14_down":v.get("p14_down"),"p90_down":v.get("p90_down"),
              "up_ok":bool((sd.get(k) or {}).get("up",True)),
              "down_ok":bool((sd.get(k) or {}).get("down",True)),"stake":None,
              "live_up":None,"live_down":None,
              "paper_up":None,"paper_down":None}
             for k,v in sorted(d.get("levels",{}).items(),key=lambda x:int(x[0]))]
        try:
            # 选择与该标的对应的账户（A=ETH / B=BTC 时各用各的 bankroll 与参数）
            target_asset=str(asset or "").upper()
            acc=None
            for _a in ACCOUNTS:
                if asset_of(_a)==target_asset:
                    acc=_a; break
            acc=acc or ACCOUNTS[0]
            cfg=read_config(acc)
            st=read_state(acc_state(acc), acc["base"])
            bank=float(st.get("bankroll") or cfg.get("bankroll") or 100.0) or 100.0
            price=float(cfg.get("kelly_calc_price") or 0.51)
            fee=float(cfg.get("fee_rate_taker") or 0.02)
            c_eff=price*(1.0+fee)
            mn=float(cfg.get("kelly_min_stake") or 1.0)
            mxp=float(cfg.get("kelly_max_pct") or 0.05)
            mx=float(cfg.get("kelly_max_stake") or 0) or 0.0
            edge_min=float(cfg.get("kelly_min_edge") or 0.006)

            def _stake(pv, frac):
                if pv is None or bank<=0: return None
                e=float(pv)-c_eff
                if e < edge_min: return None
                f=max(0.0,e/((1.0+fee)*(1.0-c_eff)))*float(frac or 0.3)
                s=bank*f
                s=max(mn,min(s,bank*mxp))
                if mx>0: s=min(s,mx)
                return round(s,2)

            for x in out:
                pu=x.get("p_up"); pd=x.get("p_down")
                x["c_eff"]=round(c_eff,4); x["fee_rate_taker"]=fee
                x["trade_up"]=bool(pu is not None and (float(pu)-c_eff)>=edge_min)
                x["trade_down"]=bool(pd is not None and (float(pd)-c_eff)>=edge_min)
                x["trade"]=bool((float(x["p"])-c_eff)>=edge_min) if x.get("p") is not None else False
                x["stake_up"]=_stake(pu if pu is not None else x.get("p"), x.get("frac_up"))
                x["stake_down"]=_stake(pd if pd is not None else x.get("p"), x.get("frac_down"))
                x["stake"]=_stake(x.get("p"), x.get("frac"))
        except Exception:
            pass
        try:
            _bf={}
            try:
                _p=os.path.join(WORK,"kelly_live_stats%s.json"%tf_sfx(tf))
                _bf=json.load(open(_p,encoding="utf-8")).get("levels") or {}
            except Exception:
                _bf={}
            _st=read_state(acc_state(ACCOUNTS[0]),ACCOUNTS[0]["base"])
            _ls=_st.get("stats") or {}
            def _mg(a,b):
                if not a: return b
                if not b: return a
                return {"n":int(a.get("n",0))+int(b.get("n",0)),
                        "w":int(a.get("w",0))+int(b.get("w",0)),
                        "pnl":round(float(a.get("pnl",0))+float(b.get("pnl",0)),4)}
            _pf={}
            try:
                _p2=os.path.join(WORK,"kelly_paper_stats%s.json"%tf_sfx(tf))
                _pf=json.load(open(_p2,encoding="utf-8")).get("levels") or {}
            except Exception:
                _pf={}
            _ps=_st.get("paper_stats") or {}
            for x in out:
                k=str(x["L"])
                x["live_up"]=_mg((_bf.get(k) or {}).get("up"),(_ls.get(k) or {}).get("up"))
                x["live_down"]=_mg((_bf.get(k) or {}).get("down"),(_ls.get(k) or {}).get("down"))
                x["paper_up"]=_mg((_pf.get(k) or {}).get("up"),(_ps.get(k) or {}).get("up"))
                x["paper_down"]=_mg((_pf.get(k) or {}).get("down"),(_ps.get(k) or {}).get("down"))
        except Exception:
            pass
        return out
    except Exception:
        return []

def mode_counters():
    def rd(name):
        try: return json.load(open(os.path.join(WORK,name),encoding="utf-8"))
        except Exception: return {}
    mA=[rd("predict_live_state.json"),rd("predict_live_state_B.json")]
    mK=[rd("predict_live_state_kelly.json"),rd("predict_live_state_B_kelly.json")]
    mg={"cycles":sum(int(x.get("cycle_count") or 0) for x in mA),
        "wins":sum(int(x.get("win_cycles") or 0) for x in mA),
        "stops":sum(int(x.get("stop_cycles") or 0) for x in mA)}
    kl={"bets":sum(int(x.get("kelly_bets") or x.get("cycle_count") or 0) for x in mK),
        "wins":sum(int(x.get("kelly_wins") or 0) for x in mK),
        "losses":sum(int(x.get("kelly_losses") or 0) for x in mK)}
    kl["rate"]=round(100.0*kl["wins"]/kl["bets"],1) if kl["bets"] else 0.0
    return {"martingale":mg,"kelly":kl}

def mode_tag():
    try:
        return "_kelly" if detect_mode().get("mode")=="kelly" else ""
    except Exception:
        return ""

def acc_suffix(acc):
    """由状态文件名推出 bot 的 SUFFIX（如 A=_kelly_15m, B=_B_kelly_15m）"""
    try:
        stem=os.path.basename(acc_state(acc))[:-5]
        return stem.replace("predict_live_state","",1)
    except Exception:
        return ""


def audit_24h(acc, hours=24):
    """汇总近 N 小时盘口审计：询价数/放行/跳过/跳过率/均值 ask/最近 3 条"""
    out={"total":0,"pass":0,"skip":0,"skip_rate":None,"avg_ask":None,"recent":[]}
    try:
        p=os.path.join(WORK,"orderbook_audit%s.jsonl"%acc_suffix(acc))
        if not os.path.exists(p):
            return out
        now=time.time()
        asks=[]; rows=[]
        with open(p,encoding="utf-8") as f:
            for line in f:
                try: d=json.loads(line)
                except Exception: continue
                if now-float(d.get("ts") or 0)/1000.0 > hours*3600: continue
                rows.append(d)
                a=d.get("ask")
                if a: asks.append(float(a))
        out["total"]=len(rows)
        out["pass"]=sum(1 for r in rows if str(r.get("action")) in ("shadow_pass","place"))
        out["skip"]=sum(1 for r in rows if str(r.get("action")) in ("shadow_skip","skip"))
        if out["total"]:
            out["skip_rate"]=round(100.0*(out["skip"])/out["total"],1)
        if asks:
            out["avg_ask"]=round(sum(asks)/len(asks),4)
        for r in rows[-3:]:
            out["recent"].append({k:r.get(k) for k in ("ts","asset","L","side","p","ask","c_eff","edge","action","skip_reason")})
    except Exception:
        pass
    return out


def risk_progress(acc, cfg, st):
    """当日亏损进度 + 回撤止损线 + 影子状态"""
    out={"daily_loss_limit_pct":float(cfg.get("daily_loss_limit_pct") or 0),
         "hard_stop_drawdown_pct":float(cfg.get("hard_stop_drawdown_pct") or 0),
         "audit_only":bool(cfg.get("audit_only")),
         "day_start_bank":float(st.get("day_start_bank") or 0),
         "daily_pnl_pct":None}
    try:
        start=float(st.get("day_start_bank") or 0)
        bank=float(st.get("bankroll") or 0)
        if start>0:
            out["daily_pnl_pct"]=round(100.0*(bank-start)/start,2)
    except Exception:
        pass
    return out

def acc_state(acc):
    stem=acc["state"][:-5]
    stem+=mode_suffix(account_mode(acc))
    stem+=tf_suffix(account_timeframe(acc))
    return stem+".json"

def config_path(acc):
    """真实配置不存在时回退到脱敏示例配置（开源导出用）"""
    stem=f"account_config_{acc['id']}{mode_suffix(account_mode(acc))}{tf_suffix(account_timeframe(acc))}"
    p=os.path.join(WORK,stem+".json")
    if not os.path.exists(p):
        return os.path.join(WORK,"account_config.example.json")
    return p

def read_config(acc):
    default={"name":"账户"+acc["id"],"number":1 if acc["id"]=="A" else 2,"asset":"BTC","min_streak":3,"max_losses":5,"base_stake":1.0,"retry_count":1,
             "profit_boost_pct":50.0,"profit_boost_base":100.0,"profit_boost_add":1,"profit_boost_mode":"dynamic","price":0.4,"carry_price":0.45,"kelly_calc_price":0.51,
             "split_enabled":False,"limit_low":0.48,"limit_high":0.54,"split_high_pct":0.5,
             "hard_stop_mode":"none","hard_stop_drawdown":0.0,"hard_stop_loss_cycles":0}
    try:
        d=json.load(open(config_path(acc),encoding="utf-8"))
        nm=str(d.get("name") or default["name"]).strip()[:20] or default["name"]
        return {
          "name":nm,
          "number":int(d.get("number") or default["number"]),
          "min_streak":max(2,min(8,int(d.get("min_streak",3)))),
          "max_losses":max(1,min(12,int(d.get("max_losses",5)))),
          "asset":("ETH" if str(d.get("asset") or "BTC").upper()=="ETH" else "BTC"),
          "base_stake":max(1.0,min(5.0,float(d.get("base_stake",1.0)))),
          "retry_count":max(0,min(10,int(d.get("retry_count",1)))),
          "profit_boost_pct":max(0.0,min(1000.0,float(d.get("profit_boost_pct",50.0)))),
          "profit_boost_base":max(0.0,float(d.get("profit_boost_base",100.0))),
          "profit_boost_add":max(0,min(3,int(d.get("profit_boost_add",1)))),
          "profit_boost_mode":("latched" if str(d.get("profit_boost_mode") or "dynamic").lower()=="latched" else "dynamic"),
          "price":round(float(d.get("price",0.4)),2),
          "carry_price":round(float(d.get("carry_price",0.45)),2),
          "kelly_calc_price":round(max(0.01,min(0.99,float(d.get("kelly_calc_price",0.51)))),2),
          "split_enabled":bool(d.get("split_enabled",False)),
          "limit_low":round(max(0.01,min(0.99,float(d.get("limit_low",0.48)))),2),
          "limit_high":round(max(0.01,min(0.99,float(d.get("limit_high",0.54)))),2),
          "split_high_pct":max(0.1,min(0.9,float(d.get("split_high_pct",0.5)))),
          "hard_stop_mode":str(d.get("hard_stop_mode") or "none").lower() if str(d.get("hard_stop_mode") or "none").lower() in ("none","drawdown","drawdown_pct","loss_cycles") else "none",
          "hard_stop_drawdown":max(0.0,float(d.get("hard_stop_drawdown") or 0)),
          "hard_stop_drawdown_pct":max(0.0,min(99.0,float(d.get("hard_stop_drawdown_pct") or 0))),
          "sizing_mode":("kelly" if str(d.get("sizing_mode") or "martingale").lower()=="kelly" else "martingale"),
          "kelly_p":max(0.5,min(0.7,float(d.get("kelly_p",0.52)))),
          "kelly_frac":max(0.0,min(1.0,float(d.get("kelly_frac",0.25)))),
          "kelly_max_pct":max(0.001,min(0.2,float(d.get("kelly_max_pct",0.05)))),
          "kelly_min_stake":max(1.0,float(d.get("kelly_min_stake",1.0))),
          "kelly_max_stake":max(0.0,float(d.get("kelly_max_stake",10.0))),
           "audit_only":bool(d.get("audit_only",False)),
           "daily_loss_limit_pct":max(0.0,min(50.0,float(d.get("daily_loss_limit_pct",8.0)))),
           "fee_rate_taker":max(0.0,min(0.1,float(d.get("fee_rate_taker",0.02)))),
          "kelly_min_edge":max(0.0,min(0.1,float(d.get("kelly_min_edge",0.006)))),
          "counter_trend_only":bool(d.get("counter_trend_only",True)),
          "hard_stop_loss_cycles":max(0,int(d.get("hard_stop_loss_cycles") or 0)),
        }
    except Exception:
        return default

def command_log(s):
    try:
        with open(os.path.join(WORK,"dashboard_commands.log"),"a",encoding="utf-8") as f:
            f.write(time.strftime("%Y-%m-%d %H:%M:%S ")+s+"\n")
    except Exception: pass

def fetch(acc):
    env=acc["env"]
    bal=baw(acc["js"],["wallet","balance","--binanceChainId","56","--json"],env)
    if not bal or not bal.get("success"):
        time.sleep(0.8)
        bal=baw(acc["js"],["wallet","balance","--binanceChainId","56","--json"],env)
    if not bal or not bal.get("success"): return None
    pos=baw(acc["js"],["prediction","position","list","--limit","10","--json"],env)
    now=time.time()
    slow=SLOW_CACHE.get(acc["id"])
    if not slow or now-slow.get("ts",0)>=SLOW_REFRESH:
        claim=baw(acc["js"],["prediction","position","list","--tab","PENDING_CLAIM","--limit","10","--json"],env)
        orders=baw(acc["js"],["prediction","order","history","--limit","3","--json"],env)
        SLOW_CACHE[acc["id"]]={"ts":now,"claim":claim,"orders":orders}
    else:
        claim=slow.get("claim"); orders=slow.get("orders")
    usdt=bnb=0.0
    for x in bal.get("data") or []:
        if x.get("symbol")=="USDT": usdt=as_float(x.get("balance"))
        if x.get("symbol")=="BNB": bnb=as_float(x.get("balance"))
    d=(pos or {}).get("data") or {}
    sm=d.get("summary") or {}; cnt=d.get("counts") or {}
    positions=(d.get("positions") or []) + (((claim or {}).get("data") or {}).get("positions") or [])
    seen=set(); merged=[]
    for p in positions:
        key=p.get("positionId") or p.get("tokenId")
        if key in seen: continue
        seen.add(key); merged.append(p)
    olist=((orders or {}).get("data") or {}).get("orders") or []
    st=read_state(acc_state(acc),acc["base"])
    cfg=read_config(acc)
    return {
      "id":acc["id"],"mode":account_mode(acc),"timeframe":account_timeframe(acc),"login_notify":read_login_notify().get(acc["id"],False),
      "login_health":fresh_login_health(acc),
      "num":cfg.get("number") or (1 if acc["id"]=="A" else 2),"label":cfg.get("name") or acc["label"],"status":health_status(acc,"CONNECTED"),
      "usdt":usdt,"bnb":bnb,
      "positions":merged,
      "pending_claim":[p for p in merged if p.get("positionStatus")=="PENDING_CLAIM"],
      "today_pnl":as_float(sm.get("todayRealizedPnl")),
      "today_pct":as_float(sm.get("todayRealizedPnlPercent")),
      "position_value":as_float(sm.get("positionValue")),
      "claimable":as_float(sm.get("totalClaimableAmount")),
      "state":st,
      "config":cfg,
      "asset":asset_of(acc),
      "audit_24h":audit_24h(acc),
      "risk":risk_progress(acc,cfg,st),
      "paused":os.path.exists(flag(acc,"PAUSE")),
      "stopped":os.path.exists(flag(acc,"STOP")),
      "last_order":olist[0] if olist else None,
      "error":None,
    }

REDEEM_LOCK=threading.Lock()

def _redeem_load(aid):
    try:
        d=json.load(open(os.path.join(WORK,f"redeem_state_{aid}.json"),encoding="utf-8"))
        return {str(k):float(v) for k,v in d.items()} if isinstance(d,dict) else {}
    except Exception:
        return {}

def _redeem_save(aid,d):
    try:
        atomic_write_json(os.path.join(WORK,f"redeem_state_{aid}.json"),d,indent=2)
    except Exception: pass

def auto_redeem_loop():
    while True:
        try:
            phase=time.time()%300
            if phase<20 or phase>285:
                time.sleep(10); continue
            for acc in ACCOUNTS:
                r=baw(acc["js"],["prediction","position","list","--tab","PENDING_CLAIM","--limit","50","--json"],acc.get("env") or {})
                ps=((r or {}).get("data") or {}).get("positions") or []
                done=_redeem_load(acc["id"]); now=time.time()
                ids=[str(p.get("tokenId")) for p in ps if p.get("tokenId") and now-float(done.get(str(p.get("tokenId")),0))>600]
                if not ids: continue
                rr=baw(acc["js"],["prediction","trade","redeem","--tokenIds",",".join(ids),
                                  "--binanceChainId","56","--json"],acc.get("env") or {})
                if rr and rr.get("success"):
                    for x in ids: done[x]=time.time()
                    _redeem_save(acc["id"],done)
                    try: notify_send(f"[{acc['label']}] BTC 5m 自动赎回",f"已提交 {len(ids)} 笔待领取仓位赎回")
                    except Exception: pass
        except Exception:
            pass
        time.sleep(90)

def stub_missing_wallet(acc):
    """账户钱包目录不存在（如 B 的 baw_b 没搬过来）时，不发网络请求，直接给占位行，避免拖慢整页刷新。"""
    st=read_state(acc_state(acc),acc["base"])
    cfg=read_config(acc)
    return {"id":acc["id"],"mode":account_mode(acc),"timeframe":account_timeframe(acc),
            "login_notify":read_login_notify().get(acc["id"],False),"login_health":"NO_WALLET",
            "num":cfg.get("number"),"label":cfg.get("name") or acc["label"],"status":"NO_WALLET",
            "usdt":float(st.get("bankroll") or 0),"bnb":0.0,"positions":[],"pending_claim":[],
            "today_pnl":0,"today_pct":0,"position_value":0,"claimable":0,"state":st,"config":cfg,
            "paused":os.path.exists(flag(acc,"PAUSE")),"stopped":os.path.exists(flag(acc,"STOP")),
            "last_order":None,"error":None}

def refresh_loop():
    global CACHE
    prev={a["id"]:None for a in ACCOUNTS}
    while True:
        phase=time.time()%300
        if phase<8 or phase>296:
            time.sleep(3); continue
        out=[]; anyerr=False
        for i,acc in enumerate(ACCOUNTS):
            try:
                if not os.path.exists(acc["js"]):
                    d=stub_missing_wallet(acc)
                else:
                    d=fetch(acc)
            except Exception as e:
                d=None
            if i < len(ACCOUNTS)-1:
                time.sleep(ACCOUNT_STAGGER)
            if d:
                prev[acc["id"]]=d; out.append(d)
            else:
                anyerr=True
                old=prev.get(acc["id"])
                if old:
                    old=dict(old)
                    st=read_state(acc_state(acc),acc["base"])
                    old["state"]=st
                    old["mode"]=account_mode(acc)
                    old["login_notify"]=read_login_notify().get(acc["id"],False)
                    old["login_health"]=fresh_login_health(acc)
                    old["paused"]=os.path.exists(flag(acc,"PAUSE"))
                    old["stopped"]=os.path.exists(flag(acc,"STOP"))
                    try:
                        if st.get("bankroll") is not None:
                            old["usdt"]=float(st.get("bankroll") or 0)
                    except Exception:
                        pass
                    old["error"]="查询失败，显示上次数据/本地资金"; old["status"]=health_status(acc,"STALE")
                    out.append(old)
                else:
                    st=read_state(acc_state(acc),acc["base"])
                    _c=read_config(acc)
                    out.append({"id":acc["id"],"mode":account_mode(acc),"timeframe":account_timeframe(acc),"login_notify":read_login_notify().get(acc["id"],False),
                                "login_health":fresh_login_health(acc),
                                "num":_c.get("number"),"label":_c.get("name") or acc["label"],"status":"UNKNOWN","usdt":float(st.get("bankroll") or 0),"bnb":0,
                                "positions":[],"pending_claim":[],"today_pnl":0,"today_pct":0,
                                "position_value":0,"claimable":0,"state":st,"last_order":None,
                                "config":read_config(acc),
                                "paused":os.path.exists(flag(acc,"PAUSE")),
                                "stopped":os.path.exists(flag(acc,"STOP")),
                                "error":"查询失败，等待重试"})
        _mtf=account_timeframe(ACCOUNTS[0]) if ACCOUNTS else "5m"
        snap=market_snapshot(tf=_mtf)
        snap_eth=market_snapshot("ETHUSDT",_mtf)
        with LOCK:
            CACHE={"ts":int(time.time()),"accounts":out,"stale":anyerr,"bot":detect_mode(),
                   "market":snap or CACHE.get("market"),"market_eth":snap_eth or CACHE.get("market_eth"),
                   "market_tf":_mtf,
                   "watchdog":read_watchdog()}
        time.sleep(REFRESH)

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def _send(self,code,body,ctype):
        self.send_response(code)
        self.send_header("Content-Type",ctype)
        self.send_header("Cache-Control","no-store, no-cache, must-revalidate")
        self.send_header("Vary","Cookie")
        self.end_headers()
        self.wfile.write(body)
    def _cookie(self,name):
        c=self.headers.get("Cookie","")
        for part in c.split(";"):
            k,_,v=part.strip().partition("=")
            if k==name: return v
        return ""
    def _session_role(self):
        tok=self._cookie(SESSION_COOKIE)
        with SESS_LOCK:
            return SESSIONS.get(tok) if tok else None
    def _new_session_cookie(self,role):
        tok=secrets.token_urlsafe(32)
        with SESS_LOCK: SESSIONS[tok]=role
        host=self.headers.get("Host","")
        secure=("example.com.com" in host) or (self.headers.get("X-Forwarded-Proto","")=="https")
        c=f"{SESSION_COOKIE}={tok}; Path=/; HttpOnly; SameSite=Lax; Max-Age=86400"
        if secure: c+="; Secure"
        return c
    def _clear_session_cookie(self):
        tok=self._cookie(SESSION_COOKIE)
        with SESS_LOCK: SESSIONS.pop(tok,None)
        return f"{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
    def _auth_role(self):
        role=self._session_role()
        if role: return role
        if not AUTH_PASS: return None
        h=self.headers.get("Authorization","")
        if not h.startswith("Basic "): return None
        try:
            u,p=base64.b64decode(h[6:]).decode("utf-8").split(":",1)
        except Exception:
            return None
        if hmac.compare_digest(u,AUTH_USER) and hmac.compare_digest(p,AUTH_PASS): return "master"
        return None
    def _serve_login(self,error="",code=200):
        self._send(code,login_page(error).encode("utf-8"),"text/html; charset=utf-8")
    def _redirect(self,loc):
        self.send_response(302)
        self.send_header("Location",loc)
        self.end_headers()
    def do_GET(self):
        parsed=urlparse(self.path)
        path=parsed.path.rstrip("/") or "/"
        if path=="/login":
            if self._session_role(): self._redirect("/")
            else: self._serve_login()
            return
        if path=="/logout":
            c=self._clear_session_cookie()
            self.send_response(302)
            self.send_header("Set-Cookie",c)
            self.send_header("Location","/login")
            self.end_headers()
            return
        if path=="/favicon.ico":
            self._send(204,b"","image/x-icon"); return
        role=self._auth_role()
        if not role:
            if path.startswith("/api/"):
                self._send(401,b'{"error":"auth required"}',"application/json; charset=utf-8")
            else:
                self._redirect("/login")
            return
        if path=="/api/status":
            with LOCK:
                payload=dict(CACHE)
            payload["role"]=role
            payload["bot"]=detect_mode()
            payload["counters"]=mode_counters()
            _tf=account_timeframe(ACCOUNTS[0]) if ACCOUNTS else "5m"
            _asset=asset_of(ACCOUNTS[0] if ACCOUNTS else None)
            payload["levels"]=p_levels(_tf,_asset)
            payload["levels_meta"]=p_update_meta(_tf,_asset)
            payload["levels_asset"]=_asset
            try:
                _by={}
                for _as in ("ETH","BTC"):
                    if p_table_file(_tf,_as):
                        _by[_as]=p_levels(_tf,_as)
                payload["levels_by_asset"]=_by
            except Exception:
                payload["levels_by_asset"]={}
            payload["levels_tf"]=_tf
            payload["regime"]=read_regime()
            payload["fill_stats"]=kelly_fill_stats()
            try:
                payload["market_scan"]=json.load(open(os.path.join(WORK,"market_p_scan.json"),encoding="utf-8"))
            except Exception:
                payload["market_scan"]={}
            self._send(200,json.dumps(payload,ensure_ascii=False).encode("utf-8"),"application/json; charset=utf-8")
        elif path in ("/","/index.html"):
            try:
                html=open(os.path.join(WORK,"dashboard.html"),encoding="utf-8").read()
                badge=('<span id="roleBadge" class="badge" style="display:none">—</span>'
                       if role=="viewer" else '<span id="roleBadge" class="badge ok">主密码</span>')
                html=html.replace('<span id="roleBadge" class="badge">—</span>',badge)
                body=html.encode("utf-8")
            except Exception:
                body=b"dashboard.html missing"
            self._send(200,body,"text/html; charset=utf-8")
        elif path=="/favicon.ico":
            self._send(204,b"","image/x-icon")
        elif path.startswith("/api/"):
            self._send(404,b"not found","text/plain")
        else:
            self._redirect("/")
    def do_POST(self):
        parsed=urlparse(self.path)
        path=parsed.path
        if path=="/login":
            ip=(self.headers.get("CF-Connecting-IP") or "").strip()
            if not ip:
                _xff=(self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
                ip=_xff or (self.client_address[0] if self.client_address else "")
            if not login_allowed(ip):
                self._serve_login("尝试次数过多，请5分钟后再试",429); return
            try:
                n=int(self.headers.get("Content-Length","0") or 0)
                raw=self.rfile.read(min(n,4096)).decode("utf-8","ignore")
                form=parse_qs(raw)
                pw=(form.get("password") or [""])[0]
            except Exception:
                self._serve_login("请求格式错误",400); return
            role=None
            if AUTH_PASS and hmac.compare_digest(pw,AUTH_PASS):
                role="master"
            elif AUTH_VIEW_PASS and hmac.compare_digest(pw,AUTH_VIEW_PASS):
                role="viewer"
            if role:
                LOGIN_FAILS.pop(ip,None)
                c=self._new_session_cookie(role)
                self.send_response(302)
                self.send_header("Set-Cookie",c)
                self.send_header("Location","/")
                self.end_headers()
                return
            add_login_fail(ip)
            self._serve_login("密码错误",401); return
        if path not in ("/api/command","/api/config","/api/mode","/api/levels","/api/account_mode","/api/account_timeframe","/api/login_notify"):
            self._send(404,b"not found","text/plain"); return
        role=self._auth_role()
        if not role:
            self._send(401,b"auth required","text/plain"); return
        if role!="master":
            self._send(403,b"read only","text/plain"); return
        try:
            n=int(self.headers.get("Content-Length","0") or 0)
            raw=self.rfile.read(min(n,4096))
            data=json.loads(raw.decode("utf-8"))
        except Exception:
            self._send(400,b"bad json","text/plain"); return
        if path=="/api/mode":
            mode=str(data.get("mode") or "").lower()
            if mode not in ("kelly","martingale","none"):
                self._send(400,b'{"ok":false,"error":"bad mode"}',"application/json; charset=utf-8"); return
            if mode=="none":
                # 停止前必须有当前模式状态；有持仓/挂单则拒绝
                cm=detect_mode().get("mode")
                if cm in ("kelly","martingale"):
                    busy=[]
                    for acc in ACCOUNTS:
                        st=read_state(acc_state(acc),acc["base"])
                        if st.get("active") or st.get("pending"):
                            busy.append(acc["id"])
                    if busy:
                        msg="有持仓/挂单，先等结算: "+",".join(busy)
                        self._send(409,json.dumps({"ok":False,"error":msg},ensure_ascii=False).encode("utf-8"),"application/json; charset=utf-8")
                        return
                cmd=[sys.executable,"-u",os.path.join(WORK,"botctl.py"),"stop"]
            else:
                cmd=[sys.executable,"-u",os.path.join(WORK,"botctl.py"),"switch",mode]
            if data.get("wait"): cmd+=["--wait",str(int(data["wait"]))]
            if data.get("force"): cmd+=["--force"]
            try:
                r=subprocess.run(cmd,cwd=WORK,capture_output=True,text=True,timeout=180,
                                 creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
                out=(r.stdout or "")+(r.stderr or "")
                ok=(r.returncode==0) and ("拒绝" not in out) and ("失败" not in out)
            except Exception as e:
                out=str(e); ok=False
            try: command_log(("stop-mode" if mode=="none" else "switch-mode "+mode))
            except Exception: pass
            body=json.dumps({"ok":ok,"mode":mode,"output":out},ensure_ascii=False).encode("utf-8")
            self._send(200 if ok else 409,body,"application/json; charset=utf-8"); return
        if path=="/api/levels":
            try: lv=str(int(data.get("level") or 0))
            except Exception:
                self._send(400,b"bad level","text/plain"); return
            if not (2<=int(lv)<=10):
                self._send(400,b"bad level","text/plain"); return
            _tf=str(data.get("tf") or (account_timeframe(ACCOUNTS[0]) if ACCOUNTS else "5m"))
            if data.get("side") in ("up","down") and data.get("frac_pct") is not None:
                fr=read_fracs(_tf)
                cur=fr.get(lv)
                if not isinstance(cur,dict):
                    cur={"up":float(cur or 0.3),"down":float(cur or 0.3)}
                cur[data["side"]]=max(0.0,min(100.0,float(data.get("frac_pct"))))/100.0
                fr[lv]=cur; write_fracs(fr,_tf)
                try: command_log("frac-toggle L%s %s=%s"%(lv,data["side"],cur[data["side"]]))
                except Exception: pass
                body=json.dumps({"ok":True,"level":int(lv),"side":data["side"],"frac":cur[data["side"]]}).encode("utf-8")
                self._send(200,body,"application/json; charset=utf-8"); return
            if data.get("side") in ("up","down"):
                sd=read_sides(_tf)
                cur=sd.get(lv) or {"up":True,"down":True}
                cur[data["side"]]=bool(data.get("enabled")); sd[lv]=cur; write_sides(sd,_tf)
                try: command_log("side-toggle L%s %s=%s"%(lv,data["side"],cur[data["side"]]))
                except Exception: pass
                body=json.dumps({"ok":True,"level":int(lv),"side":data["side"],"enabled":cur[data["side"]]}).encode("utf-8")
                self._send(200,body,"application/json; charset=utf-8"); return
            en=bool(data.get("enabled"))
            d=read_levels(_tf); d[lv]=en; write_levels(d,_tf)
            fr=read_fracs(_tf)
            if data.get("frac_pct") is not None:
                try:
                    f=max(0.0,min(100.0,float(data.get("frac_pct"))))/100.0
                    fr[lv]=f; write_fracs(fr,_tf)
                except Exception:
                    self._send(400,b"bad frac","text/plain"); return
            try: command_log("level-toggle L%s=%s frac=%s"%(lv,en,fr.get(lv)))
            except Exception: pass
            body=json.dumps({"ok":True,"level":int(lv),"enabled":en,"frac":fr.get(lv)}).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8"); return
        if path=="/api/account_timeframe":
            aid=str(data.get("account") or "").upper()
            tf=str(data.get("timeframe") or "5m").lower()
            acc=next((a for a in ACCOUNTS if a["id"]==aid),None)
            if not acc:
                self._send(400,b'{"ok":false,"error":"bad account"}',"application/json; charset=utf-8"); return
            ok,msg=set_account_timeframe(acc,tf)
            body=json.dumps({"ok":ok,"account":aid,"timeframe":tf,"message":msg},ensure_ascii=False).encode("utf-8")
            self._send(200 if ok else 409,body,"application/json; charset=utf-8"); return
        if path=="/api/account_mode":
            aid=str(data.get("account") or "").upper()
            mode=str(data.get("mode") or "none").lower()
            acc=next((a for a in ACCOUNTS if a["id"]==aid),None)
            if not acc:
                self._send(400,b'{"ok":false,"error":"bad account"}',"application/json; charset=utf-8"); return
            ok,msg=set_account_strategy(acc,mode)
            body=json.dumps({"ok":ok,"account":aid,"mode":mode,"message":msg},ensure_ascii=False).encode("utf-8")
            self._send(200 if ok else 409,body,"application/json; charset=utf-8"); return
        if path=="/api/login_notify":
            aid=str(data.get("account") or "").upper()
            if aid not in ("A","B"):
                self._send(400,b'{"ok":false,"error":"bad account"}',"application/json; charset=utf-8"); return
            d=read_login_notify(); d[aid]=bool(data.get("enabled")); write_login_notify(d)
            try: command_log("login-notify %s=%s"%(aid,d[aid]))
            except Exception: pass
            body=json.dumps({"ok":True,"account":aid,"enabled":d[aid]},ensure_ascii=False).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8"); return
        if path=="/api/config":
            who=str(data.get("account") or "").upper()
            acc=next((a for a in ACCOUNTS if a["id"]==who),None)
            if not acc:
                self._send(400,b"bad account","text/plain"); return
            try:
                try:
                    _raw_fp=config_path(acc)
                    with open(_raw_fp,encoding="utf-8") as _f:
                        raw_disk=json.load(_f)
                except Exception:
                    raw_disk={}
                cur=read_config(acc)
                nm=str(data.get("name") or cur["name"]).strip()[:20]
                # 硬止损改为“历史最高权益回撤百分比”；绝对值字段保留但不再使用（兼容旧配置）
                hpct=round(float(data.get("hard_stop_drawdown_pct", cur.get("hard_stop_drawdown_pct", 0)) or 0),2)
                hpct=max(0.0,min(99.0,hpct))
                hmode="drawdown_pct" if hpct>0 else "none"
                hdd=0.0
                cfg={
                  "name":nm,
                  "number":int(cur.get("number") or (1 if acc["id"]=="A" else 2)),
                  "min_streak":int(data.get("min_streak")),
                  "max_losses":int(data.get("max_losses")),
                  "asset":("ETH" if str(data.get("asset") or "BTC").upper()=="ETH" else "BTC"),
                  "base_stake":round(float(data.get("base_stake", 1.0)),2),
                  "retry_count":int(data.get("retry_count", 1)),
                  "profit_boost_pct":round(float(data.get("profit_boost_pct") or 0),2),
                  "profit_boost_base":round(float(data.get("profit_boost_base") or 0),2),
                  "profit_boost_add":int(data.get("profit_boost_add") or 0),
                  "profit_boost_mode":str(data.get("profit_boost_mode") or "dynamic").lower(),
                  "price":round(float(data.get("price")),2),
                  "carry_price":round(float(data.get("carry_price") if data.get("carry_price") is not None else cur.get("carry_price",0.45)),2),
                  "kelly_calc_price":round(float(data.get("kelly_calc_price") if data.get("kelly_calc_price") is not None else cur.get("kelly_calc_price",0.51)),2),
                  "hard_stop_mode":hmode,
                  "hard_stop_drawdown":hdd,
                  "hard_stop_drawdown_pct":hpct,
                  "hard_stop_loss_cycles":0,
                  "sizing_mode":("kelly" if str(cur.get("sizing_mode") or "martingale")=="kelly" else "martingale"),
                  "kelly_p":round(float(data.get("kelly_p_pct") or (cur.get("kelly_p",0.52)*100))/100,4),
                  "kelly_frac":round(float(data.get("kelly_frac") or cur.get("kelly_frac",0.25)),3),
                  "kelly_max_pct":round(float(data.get("kelly_max_pct_pct") or (cur.get("kelly_max_pct",0.05)*100))/100,4),
  "kelly_min_edge":round(float(data.get("kelly_min_edge_pct") or (cur.get("kelly_min_edge",0.006)*100))/100,4),
                  "kelly_min_stake":round(float(data.get("kelly_min_stake") or cur.get("kelly_min_stake",1.0)),2),
                  "kelly_max_stake":round(float(data.get("kelly_max_stake") if data.get("kelly_max_stake") is not None else cur.get("kelly_max_stake",10.0)),2),
                  "counter_trend_only":(str(data.get("counter_trend_only")).lower() in ("true","1","on","yes")) if data.get("counter_trend_only") is not None else bool(cur.get("counter_trend_only",True)),
                   # ---- 拆腿参数：页面未提交时保留现值，避免一次保存把字段删掉（2026-11-19 事故）----
                   "split_enabled":bool(str(data.get("split_enabled", cur.get("split_enabled", False))).lower() in ("true","1","on","yes")),
                   "limit_low":round(max(0.01,min(0.99,float(data.get("limit_low", cur.get("limit_low",0.48))))),2),
                   "limit_high":round(max(0.01,min(0.99,float(data.get("limit_high", cur.get("limit_high",0.54))))),2),
                   "split_high_pct":max(0.1,min(0.9,float(data.get("split_high_pct", cur.get("split_high_pct",0.5))))),
                }
                # 以磁盘原始配置为底，只覆盖上面显式计算的字段，保留 audit_only 等未被前端提交的新字段
                cfg=merge_config(raw_disk,cfg)
            except Exception:
                self._send(400,b"bad values","text/plain"); return
            if not cfg["name"]:
                self._send(400,b"bad name","text/plain"); return
            if not (2<=cfg["min_streak"]<=8 and 1<=cfg["max_losses"]<=12 and cfg["asset"] in ("BTC","ETH") and 1<=cfg["base_stake"]<=5 and 0<=cfg["retry_count"]<=10
                       and 0<=cfg["profit_boost_pct"]<=1000 and 0<=cfg["profit_boost_base"]<=1000000000
                       and 0<=cfg["profit_boost_add"]<=3 and cfg["profit_boost_mode"] in ("dynamic","latched")
                       and 0.1<=cfg["price"]<=0.99 and 0.1<=cfg["kelly_calc_price"]<=0.99 and 0.1<=cfg["carry_price"]<=0.99 and 0<=cfg["hard_stop_drawdown"]<=100000 and 0<=cfg["hard_stop_loss_cycles"]<=100):
                self._send(400,b"out of range","text/plain"); return
            try:
                with open(config_path(acc),"w",encoding="utf-8") as f:
                    json.dump(cfg,f,ensure_ascii=False,indent=2)
            except Exception:
                self._send(500,b"write failed","text/plain"); return
            with LOCK:
                for row in CACHE.get("accounts",[]):
                    if row.get("id")==acc["id"]:
                        row["config"]=cfg
                        row["label"]=cfg["name"]
            command_log("config "+who+" "+json.dumps(cfg,ensure_ascii=False))
            body=json.dumps({"ok":True,"account":who,"config":cfg},ensure_ascii=False).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8")
            return
        if str(data.get("action") or "").lower()=="close":
            who=str(data.get("account") or "").upper()
            acc=next((a for a in ACCOUNTS if a["id"]==who),None)
            if not acc:
                self._send(400,b"bad account","text/plain"); return
            pos=baw(acc["js"],["prediction","position","list","--limit","20","--json"],acc["env"])
            plist=((pos or {}).get("data") or {}).get("positions") or []
            closed=[]
            for p in plist:
                token=p.get("tokenId"); topic=p.get("marketTopicId")
                shares=as_float(p.get("shares"))
                status=str(p.get("positionStatus") or "").upper()
                if not token or shares<=0: continue
                if p.get("canClaim") or status=="PENDING_CLAIM":
                    rr=baw(acc["js"],["prediction","trade","redeem","--tokenIds",str(token),
                                      "--binanceChainId","56","--json"],acc["env"])
                    if rr and rr.get("success"):
                        closed.append({"tokenId":token,"mode":"redeem","shares":shares})
                    continue
                if status not in ("ONGOING","OPEN",""): continue
                q=baw(acc["js"],["prediction","trade","quote","--binanceChainId","56",
                                  "--tokenId",str(token),"--marketTopicId",str(topic),
                                  "--side","SELL","--amount",str(shares),
                                  "--orderType","MARKET","--json"],acc["env"])
                if not q or not q.get("success"): continue
                qd=q.get("data") or {}; qid=qd.get("quoteId")
                if not qid: continue
                po=baw(acc["js"],["prediction","trade","place-order","--quoteId",str(qid),
                                  "--orderType","MARKET","--slippageBps",
                                  str(qd.get("slippageBps",1000)),"--json"],acc["env"])
                if po and po.get("success"):
                    closed.append({"tokenId":token,"mode":"sell","shares":shares,
                                   "orderId":(po.get("data") or {}).get("orderId")})
            if not closed:
                body=json.dumps({"ok":False,"error":"没有可平仓持仓或平仓失败"},ensure_ascii=False).encode("utf-8")
                self._send(400,body,"application/json; charset=utf-8"); return
            command_log(f"close {who} {len(closed)}")
            notify_change(acc,"已平仓",f"已处理 {len(closed)} 个持仓")
            body=json.dumps({"ok":True,"action":"close","account":who,"closed":closed},ensure_ascii=False).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8"); return
        if str(data.get("action") or "").lower()=="watchdog":
            try:
                subprocess.run([sys.executable,"-u",os.path.join(WORK,"watchdog.py")],cwd=WORK,timeout=60,
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                               creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
            except Exception: pass
            body=json.dumps({"ok":True,"action":"watchdog","watchdog":read_watchdog()},ensure_ascii=False).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8"); return
        if str(data.get("action") or "").lower()=="cancel":
            who=str(data.get("account") or "").upper()
            acc=next((a for a in ACCOUNTS if a["id"]==who),None)
            oid=str(data.get("orderId") or "").strip()
            scope=str(data.get("scope") or "order").lower()
            if scope not in ("order","cycle"): scope="order"
            if not acc or not oid:
                self._send(400,b"bad cancel","text/plain"); return
            r=baw(acc["js"],["prediction","trade","cancel","--orderIds",oid,"--json"],acc["env"])
            if not r or not r.get("success"):
                body=json.dumps({"ok":False,"error":"撤单失败"},ensure_ascii=False).encode("utf-8")
                self._send(400,body,"application/json; charset=utf-8"); return
            if scope=="cycle":
                try:
                    open(flag(acc,"CYCLE_STOP"),"a").close()
                except Exception:
                    pass
                command_log(f"cancel-cycle {who} {oid}")
                notify_change(acc,"已终止本周期",f"订单 {oid} 已撤销\n本周期结束，等待新信号")
            else:
                command_log(f"cancel-order {who} {oid}")
                notify_change(acc,"已终止本次下单",f"订单 {oid} 已撤销\n本周期保留，下一轮按规则重试")
            body=json.dumps({"ok":True,"action":"cancel","account":who,"orderId":oid,"scope":scope},ensure_ascii=False).encode("utf-8")
            self._send(200,body,"application/json; charset=utf-8"); return
        action=str(data.get("action") or "").lower()
        who=str(data.get("account") or "all").upper()
        if action not in ("pause","resume","stop","start") or who not in ("A","B","ALL"):
            self._send(400,b"bad action","text/plain"); return
        targets=ACCOUNTS if who=="ALL" else [a for a in ACCOUNTS if a["id"]==who]
        if not targets:
            self._send(400,b"bad account","text/plain"); return
        changed=[]
        notes=[]
        if action=="stop":
            busy=[a["id"] for a in targets if state_pending(a)]
            if busy:
                msg="有持仓/挂单，先暂停等结算: "+",".join(busy)
                self._send(409,json.dumps({"ok":False,"error":msg},ensure_ascii=False).encode("utf-8"),"application/json; charset=utf-8")
                return
            for a in targets:
                fp=flag(a,"STOP")
                if not os.path.exists(fp):
                    try:
                        open(fp,"a").close()
                        changed.append((a,"已停止","机器人进程退出，已有持仓会先结算"))
                    except Exception: pass
        elif action=="pause":
            for a in targets:
                fp=flag(a,"PAUSE")
                if not os.path.exists(fp):
                    try:
                        open(fp,"a").close()
                        changed.append((a,"已暂停","暂停开新单，已有持仓继续处理"))
                    except Exception: pass
        elif action=="start":
            for a in targets:
                started,msg=start_bot(a)
                command_log(f"start {a['id']}: {msg}")
                notes.append(f"{a['id']}: {msg}")
                if started:
                    changed.append((a,"已启动","机器人进程已重新拉起"))
        elif action=="resume":
            for a in targets:
                try:
                    if os.path.exists(flag(a,"STOP")):
                        started,msg=start_bot(a)
                        command_log(f"resume-start {a['id']}: {msg}")
                        notes.append(f"{a['id']}: {msg}")
                        if started: changed.append((a,"已启动","机器人进程已重新拉起"))
                    else:
                        fp=flag(a,"PAUSE")
                        if os.path.exists(fp):
                            os.remove(fp)
                            changed.append((a,"已继续","恢复开新单"))
                except Exception: pass
        for a,status,detail in changed:
            notify_change(a,status,detail)
        command_log(f"{action} {who}")
        # 立即刷新缓存中的状态，避免等15秒
        with LOCK:
            for row in CACHE.get("accounts",[]):
                acct=next((a for a in ACCOUNTS if a["id"]==row.get("id")),None)
                if acct:
                    row["paused"]=os.path.exists(flag(acct,"PAUSE"))
                    row["stopped"]=os.path.exists(flag(acct,"STOP"))
        body=json.dumps({"ok":(bool(changed) or not notes),"action":action,"account":who,"changed":[a["id"] for a,_,_ in changed],
                          "output":" ｜ ".join(notes)},ensure_ascii=False).encode("utf-8")
        self._send(200,body,"application/json; charset=utf-8")

if __name__=="__main__":
    # 单实例保护：端口已被占用（例如任务重复拉起）就直接退出，避免两个进程互相踩
    import socket
    _probe=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    try:
        _probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        _probe.bind(("0.0.0.0",PORT))
    except OSError:
        print(f"port {PORT} already in use, exit",flush=True)
        raise SystemExit(0)
    finally:
        try: _probe.close()
        except Exception: pass
    threading.Thread(target=refresh_loop,daemon=True).start()
    threading.Thread(target=auto_redeem_loop,daemon=True).start()
    print(f"dashboard http://127.0.0.1:{PORT}",flush=True)
    ThreadingHTTPServer(("0.0.0.0",PORT),Handler).serve_forever()
