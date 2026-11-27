#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Gate 2.2 单测：双标的含费率 p_levels 与审计汇总"""
import importlib.util, os, sys, unittest

LIVE = os.getenv("BOT_BASE_DIR", ".")
DASH = os.path.join(LIVE, "dashboard_server.py")


def load_dash():
    sys.path.insert(0, LIVE)
    spec = importlib.util.spec_from_file_location("dash_lv", DASH)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestLevelsPerAsset(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.d = load_dash()

    def test_both_assets_loaded(self):
        for a in ("ETH", "BTC"):
            lv = self.d.p_levels("15m", a)
            self.assertTrue(lv, "%s 表为空" % a)
            self.assertGreaterEqual(len(lv), 2)

    def test_fee_aware_flags(self):
        lv = {x["L"]: x for x in self.d.p_levels("15m", "ETH")}
        x = lv[2]
        # ETH L2: p_down≈0.5439 > c_eff(0.51*1.02=0.5202) → 可交易；p_up≈0.4714 → 不可
        self.assertAlmostEqual(x["c_eff"], 0.5202, places=4)
        self.assertTrue(x["trade_down"])
        self.assertFalse(x["trade_up"])
        self.assertIsNotNone(x["stake_down"])
        self.assertIsNone(x["stake_up"])

    def test_audit_suffix_paths(self):
        for acc in self.d.ACCOUNTS:
            sfx = self.d.acc_suffix(acc)
            self.assertTrue(sfx == "" or sfx.startswith("_"), sfx)
            self.assertNotIn(":", sfx)      # 不得包含盘符
            self.assertNotIn("\\", sfx)


if __name__ == "__main__":
    unittest.main(verbosity=2)
