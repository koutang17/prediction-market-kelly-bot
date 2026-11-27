#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 单测：/api/config 保存时不得抹除前端未提交的新字段"""
import importlib.util, os, sys, unittest

LIVE = os.getenv("BOT_BASE_DIR", ".")
DASH = os.path.join(LIVE, "dashboard_server.py")


def load_dash():
    sys.path.insert(0, LIVE)
    spec = importlib.util.spec_from_file_location("dash_p0", DASH)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class TestConfigMerge(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.d = load_dash()

    def test_preserves_new_fields(self):
        raw = {"asset": "ETH", "audit_only": True, "daily_loss_limit_pct": 8.0,
               "fee_rate_taker": 0.02, "kelly_max_stake": 3.0}
        computed = {"asset": "ETH", "kelly_max_stake": 3.0}   # 前端未提交新字段
        out = self.d.merge_config(raw, computed)
        self.assertIs(out["audit_only"], True)
        self.assertEqual(out["daily_loss_limit_pct"], 8.0)
        self.assertEqual(out["fee_rate_taker"], 0.02)
        self.assertEqual(out["kelly_max_stake"], 3.0)

    def test_computed_overrides(self):
        raw = {"asset": "ETH", "kelly_max_stake": 3.0}
        out = self.d.merge_config(raw, {"kelly_max_stake": 5.0})
        self.assertEqual(out["kelly_max_stake"], 5.0)
        self.assertEqual(out["asset"], "ETH")

    def test_read_config_passes_new_fields(self):
        cfg = self.d.read_config(self.d.ACCOUNTS[1])
        for k in ("audit_only", "daily_loss_limit_pct", "fee_rate_taker"):
            self.assertIn(k, cfg, "%s 未透传" % k)


if __name__ == "__main__":
    unittest.main(verbosity=2)
