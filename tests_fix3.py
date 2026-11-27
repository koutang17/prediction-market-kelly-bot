#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""定点修复单测：双表校验 + 赎回后 bankroll 不重复叠加"""
import importlib.util, json, os, sys, tempfile, unittest

LIVE = os.getenv("BOT_BASE_DIR", ".")


def load(name, path):
    sys.path.insert(0, LIVE)
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestDailyTableCheck(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.d = load("daily_fix3", os.path.join(LIVE, "update_kelly_daily.py"))

    def _mk(self, tmp, btc_upd, eth_upd, btc=True, eth=True):
        if btc:
            json.dump({"updated_at": btc_upd}, open(os.path.join(tmp, "kelly_p_table_BTC_15m.json"), "w", encoding="utf-8"))
        if eth:
            json.dump({"updated_at": eth_upd}, open(os.path.join(tmp, "kelly_p_table_ETH_15m.json"), "w", encoding="utf-8"))
        self.d.TABLES = [("BTC", os.path.join(tmp, "kelly_p_table_BTC_15m.json")),
                         ("ETH", os.path.join(tmp, "kelly_p_table_ETH_15m.json"))]

    def test_both_today_passes(self):
        tmp = tempfile.mkdtemp()
        self._mk(tmp, "2026-11-27 19:40:00", "2026-11-27 19:40:10")
        ok, rows, bad = self.d.table_status("2026-11-27")
        self.assertTrue(ok)
        self.assertEqual(bad, [])

    def test_eth_stale_fails_naming_asset(self):
        tmp = tempfile.mkdtemp()
        self._mk(tmp, "2026-11-27 19:40:00", "2026-11-26 09:10:00")
        ok, rows, bad = self.d.table_status("2026-11-27")
        self.assertFalse(ok)
        self.assertEqual(bad, ["ETH"])

    def test_btc_missing_fails_naming_asset(self):
        tmp = tempfile.mkdtemp()
        self._mk(tmp, "", "2026-11-27 19:40:10", btc=False, eth=True)
        ok, rows, bad = self.d.table_status("2026-11-27")
        self.assertFalse(ok)
        self.assertEqual(bad, ["BTC"])


class TestResolveBankroll(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.L = load("life_fix3", os.path.join(LIVE, "lifecycle.py"))

    def test_redeemed_uses_wallet_only(self):
        v, mode = self.L.resolve_bankroll(286.430734, 5.88, True, 292.31, 2.88)
        self.assertAlmostEqual(v, 286.430734, places=6)
        self.assertEqual(mode, "wallet_after_redeem")

    def test_not_redeemed_adds_claimable(self):
        v, mode = self.L.resolve_bankroll(100.0, 2.5, False, 99.0, 1.0)
        self.assertAlmostEqual(v, 102.5, places=6)
        self.assertEqual(mode, "wallet_plus_claimable")

    def test_query_failed_falls_back_to_pnl(self):
        v, mode = self.L.resolve_bankroll(None, 0.0, False, 100.0, 1.5)
        self.assertAlmostEqual(v, 101.5, places=6)
        self.assertEqual(mode, "fallback_pnl")


class TestPeakNeverDown(unittest.TestCase):
    """反向用例：真实权益跌破峰值时，startup_reconcile 不得下调 eq_peak_bal"""

    @classmethod
    def setUpClass(cls):
        cls.bot = load("bot_peak", os.path.join(LIVE, "predict_live_bot_kelly.py"))

    def setUp(self):
        import tempfile
        b = self.bot
        self.tmp = tempfile.mkdtemp(prefix="peak_")
        b.WORKDIR = self.tmp
        b.SUFFIX = "_peak"
        b.PAUSE_F = os.path.join(self.tmp, "PAUSE_peak")
        b.save_state = lambda st: None
        b.notify_send = lambda *a, **k: True
        b.CFG.update({"daily_loss_limit_pct": 8.0, "chain": "56"})

        def fake_baw(*a, **k):
            if "wallet" in a:
                return {"success": True, "data": [{"symbol": "USDT", "balance": "240.00"}]}
            return {"success": True, "data": {"positions": [], "orders": [],
                                              "summary": {"totalClaimableAmount": 0.0}}}
        b.baw = fake_baw

    def test_peak_not_lowered_on_drawdown(self):
        b = self.bot
        st = {"pending": None, "bankroll": 286.43, "eq_peak_bal": 286.43,
              "day_start_bank": 286.43}
        b.startup_reconcile(st)
        self.assertAlmostEqual(float(st["eq_peak_bal"]), 286.43, places=4)
        self.assertAlmostEqual(float(st["bankroll"]), 240.00, places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
