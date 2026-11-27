#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Phase 2 场景自检（离线，不联网、不下单）

覆盖：含费率门禁、盘口归因、订单锁 Fail-Closed、启动对账、单日亏损上限
"""
import importlib.util, json, os, sys, tempfile, time, unittest
from datetime import datetime, timezone, timedelta

LIVE = os.getenv("BOT_BASE_DIR", ".")
BOT = os.path.join(LIVE, "predict_live_bot_kelly.py")
TZ = timezone(timedelta(hours=8))


def load_bot():
    sys.path.insert(0, LIVE)
    spec = importlib.util.spec_from_file_location("bot_p2", BOT)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestPhase2(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bot = load_bot()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="p2_")
        b = self.bot
        b.WORKDIR = self.tmp
        b.SUFFIX = "_test"
        b.PAUSE_F = os.path.join(self.tmp, "PAUSE_test")
        b.ORDER_LOCK_F = os.path.join(self.tmp, "order.lock")
        b.save_state = lambda st: None
        b.notify_send = lambda *a, **k: True
        b.CFG.update({"kelly_min_edge": 0.006, "kelly_min_stake": 1.0, "kelly_max_pct": 0.02,
                      "kelly_max_stake": 20.0, "daily_loss_limit_pct": 8.0, "fee_rate_taker": 0.02,
                      "hard_stop_mode": "none"})

    # 1. 含费率门禁：ask=0.54, p=0.545 → c_eff=0.5508 > p，必须拒单
    def test_gate_blocks_negative_edge(self):
        import lifecycle as L
        f, ce, edge = L.kelly_f(0.545, 0.54, 0.02, 0.006)
        self.assertAlmostEqual(ce, 0.5508, places=6)
        self.assertEqual(f, 0.0)
        self.assertLess(edge, 0.006)

    def test_gate_allows_positive_edge(self):
        import lifecycle as L
        f, ce, edge = L.kelly_f(0.57, 0.51, 0.02, 0.006)
        self.assertGreater(f, 0.0)
        self.assertGreater(edge, 0.006)

    # 2. 盘口归因落盘
    def test_audit_written_on_skip(self):
        b = self.bot
        st = {"level": 3, "kelly_p": 0.545}
        b.audit_orderbook(st, {"ot": 1795613400000}, "UP", 0.545, 0.54, 0.51, "taker",
                          0.5508, -0.0058, 0.0, "skip", "edge<min")
        p = os.path.join(self.tmp, "orderbook_audit_test.jsonl")
        self.assertTrue(os.path.exists(p))
        row = json.loads(open(p, encoding="utf-8").read().strip().splitlines()[-1])
        self.assertEqual(row["action"], "skip")
        self.assertAlmostEqual(row["ask"], 0.54)
        self.assertAlmostEqual(row["c_eff"], 0.5508, places=4)

    # 3. 订单锁 Fail-Closed
    def test_order_lock_fail_closed(self):
        b = self.bot
        b.ORDER_LOCK_F = os.path.join(self.tmp, "no_such_dir", "lock")   # 必失败路径
        self.assertFalse(b.acquire_order_lock())

    def test_order_lock_acquire_release(self):
        b = self.bot
        self.assertTrue(b.acquire_order_lock())
        b.release_order_lock()
        self.assertFalse(os.path.exists(b.ORDER_LOCK_F))

    # 4. 启动对账：本地无 pending 但交易所有 ONGOING → 写 PAUSE
    def test_startup_reconcile_pauses(self):
        b = self.bot
        pos = {"success": True, "data": {"positions": [{"tokenId": "x", "positionStatus": "ONGOING"}]}}
        hist = {"success": True, "data": {"orders": []}}
        b.baw = lambda *a, **k: (pos if "position" in a else hist)
        st = {"pending": None}
        ok = b.startup_reconcile(st)
        self.assertFalse(ok)
        self.assertTrue(os.path.exists(b.PAUSE_F))

    def test_startup_reconcile_ok_when_clean(self):
        b = self.bot
        empty = {"success": True, "data": {"positions": [], "orders": []}}
        b.baw = lambda *a, **k: empty
        ok = b.startup_reconcile({"pending": None})
        self.assertTrue(ok)
        self.assertFalse(os.path.exists(b.PAUSE_F))

    # 5. 单日亏损上限
    def test_daily_loss_limit_triggers(self):
        b = self.bot
        b.CFG["daily_loss_limit_pct"] = 8.0
        today = datetime.now(TZ).strftime("%Y-%m-%d")
        st = {"bankroll": 90.0, "cum_pnl": -10.0, "eq_peak": 10.0,
              "day_key": today, "day_start_bank": 100.0, "hard_stop_active": False}
        self.assertTrue(b.hard_stop_check(st))
        self.assertTrue(os.path.exists(b.PAUSE_F))
        self.assertIn("当日亏损", st.get("hard_stop_reason", ""))

    def test_daily_loss_limit_not_triggered(self):
        b = self.bot
        today = datetime.now(TZ).strftime("%Y-%m-%d")
        st = {"bankroll": 97.0, "cum_pnl": -3.0, "eq_peak": 10.0,
              "day_key": today, "day_start_bank": 100.0, "hard_stop_active": False}
        self.assertFalse(b.hard_stop_check(st))




class TestAuditOnly(unittest.TestCase):
    """audit_only 只询价落盘，严禁 place-order / 写 pending"""

    def setUp(self):
        self.bot = load_bot()
        self.tmp = tempfile.mkdtemp(prefix="shadow_")
        b = self.bot
        b.WORKDIR = self.tmp
        b.SUFFIX = "_shadow"
        b.CFG.update({"asset": "ETH", "audit_only": True, "price": 0.51, "chain": "56",
                      "fee_rate_taker": 0.02, "kelly_min_edge": 0.006, "kelly_min_stake": 1.0,
                      "kelly_max_pct": 0.02, "kelly_max_stake": 3.0})
        b.market = lambda target: {"up": "UTOK", "down": "DTOK", "topicId": 111, "marketId": 222}
        b.calls = []

        def fake_baw(*args, **kw):
            b.calls.append(args)
            if "quote" in args:
                return {"success": True, "data": {"quoteId": "Q1", "lastPrice": 0.50, "slippageBps": 1000}}
            if "place-order" in args:
                raise AssertionError("audit_only 模式禁止调用 place-order")
            return {"success": True, "data": {}}

        b.baw = fake_baw

    def test_shadow_no_place_order(self):
        b = self.bot
        st = {"level": 2, "kelly_p": 0.56, "bankroll": 100.0}
        ok = b.shadow_order(st, {"ot": 1795614000000}, "DOWN")
        self.assertTrue(ok)
        self.assertFalse(any("place-order" in c for c in b.calls), "不得调用 place-order")
        self.assertFalse(any("pending" in str(k) for k in st), "不得写 pending")
        p = os.path.join(self.tmp, "orderbook_audit_shadow.jsonl")
        self.assertTrue(os.path.exists(p))
        row = json.loads(open(p, encoding="utf-8").read().strip().splitlines()[-1])
        self.assertIn(row["action"], ("shadow_pass", "shadow_skip"))
        self.assertEqual(row["mode"], "taker")
        self.assertAlmostEqual(row["c_eff"], 0.51, places=4)

    def test_shadow_skip_when_edge_negative(self):
        b = self.bot
        st = {"level": 2, "kelly_p": 0.50, "bankroll": 100.0}   # p < c_eff
        b.shadow_order(st, {"ot": 1795614000000}, "DOWN")
        p = os.path.join(self.tmp, "orderbook_audit_shadow.jsonl")
        row = json.loads(open(p, encoding="utf-8").read().strip().splitlines()[-1])
        self.assertEqual(row["action"], "shadow_skip")


if __name__ == "__main__":
    unittest.main(verbosity=2)
