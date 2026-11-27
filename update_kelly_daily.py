#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每天跑一次 update_kelly_p.py 15m，并校验表是否真的更新到当天；失败/没更新就发企业微信。

由计划任务 'Kelly P Table Daily' 在每天 09:10 触发（pythonw，无窗口）。
"""
import json, os, subprocess, sys
from datetime import datetime, timezone, timedelta

WD = os.getenv("BOT_BASE_DIR", ".")
PYEXE = sys.executable
TZ = timezone(timedelta(hours=8))
LOG = os.path.join(WD, "kelly_p_update_daily.log")
TABLES = [("BTC", os.path.join(WD, "kelly_p_table_BTC_15m.json")),
          ("ETH", os.path.join(WD, "kelly_p_table_ETH_15m.json"))]


def table_status(today):
    """逐表校验 updated_at 是否为当日；返回 (ok, rows, bad_assets)"""
    rows = []; bad = []
    for asset, path in TABLES:
        upd = ""
        try:
            upd = str(json.load(open(path, encoding="utf-8")).get("updated_at") or "")
        except Exception as e:
            upd = "读取失败: %s" % e
        ok = upd.startswith(today)
        rows.append("%s updated_at=%s %s" % (asset, upd or "?", "OK" if ok else "FAIL"))
        if not ok:
            bad.append(asset)
    return (len(bad) == 0), rows, bad

sys.path.insert(0, WD)
try:
    from notify import send as notify_send
except Exception:
    def notify_send(t, b=""):
        return False


def log(s):
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write("%s  %s\n" % (datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S"), s))
    except Exception:
        pass


def main():
    out = ""
    try:
        r = subprocess.run([PYEXE, "update_kelly_p.py", "15m"], cwd=WD,
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=600)
        out = ((r.stdout or "") + (r.stderr or "")).strip()
    except Exception as e:
        out = "运行异常: %s" % e

    today = datetime.now(TZ).strftime("%Y-%m-%d")
    ok, rows, bad = table_status(today)
    tail = out.splitlines()[-1][:160] if out else ""
    log(("OK " if ok else "FAIL ") + " | ".join(rows) + (" | " + tail if tail else ""))
    if not ok:
        body = ("时间: %s\n未更新的表: %s\n逐表状态:\n%s\n期望日期: %s\n\n输出尾部:\n%s"
                % (datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S"), ", ".join(bad) or "(读取失败)",
                   "\n".join(rows), today, "\n".join(out.splitlines()[-8:])))
        notify_send("【告警】凯利胜率表没更新: " + ", ".join(bad) if bad else "【告警】凯利胜率表没更新", body)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
