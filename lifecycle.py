#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生命周期辅助：标的切换与跨标的结算的纯函数（无副作用，便于单测）

设计目标：
1. 主循环在「拉行情/找市场」之前先重载配置与标的，避免切换滞后一周期；
2. pending 记录本轮所用标的，结算时按记录结算，绝不跟随当前配置串标；
3. 老状态文件（无 asset 字段）向后兼容：回填为 state.asset，再退回 CFG。
"""

VALID_ASSETS = ("BTC", "ETH")


def norm_asset(value, default="BTC"):
    a = str(value or "").strip().upper()
    return a if a in VALID_ASSETS else str(default or "BTC").upper()


def pending_meta(asset, symbol, market):
    """构造 pending 的标的元信息（对市场对象做 None 保护）"""
    a = norm_asset(asset)
    m = market or {}
    return {
        "asset": a,
        "symbol": str(symbol or (a + "USDT")),
        "marketTopicId": m.get("topicId"),
        "marketId": m.get("marketId"),
    }


def pending_asset(pending, state=None, cfg_asset=None):
    """取本轮 pending 实际使用的标的：pending > state > 配置（老数据回填）"""
    if pending:
        for key in ("asset", "symbol"):
            v = pending.get(key)
            if v:
                return norm_asset(v[:3] if key == "symbol" else v)
    if state:
        v = state.get("asset")
        if v:
            return norm_asset(v)
    return norm_asset(cfg_asset)


def is_cross_asset(pending, cfg_asset, state=None):
    """本轮 pending 的标的是否与当前配置不同（需要审计并告警）"""
    pa = pending_asset(pending, state, cfg_asset)
    ca = norm_asset(cfg_asset, pa)
    return pa != ca


def settle_market(pending, symbol_of=None):
    """结算时该用的标的；symbol_of(asset) 便于注入测试替身"""
    a = pending_asset(pending)
    return a + "USDT" if symbol_of is None else symbol_of(a)

def c_effective(price, fee_rate):
    try:
        return float(price) * (1.0 + float(fee_rate))
    except Exception:
        return 1.0


def kelly_f(p, price, fee_rate, min_edge=0.006):
    ce = c_effective(price, fee_rate)
    if ce >= 1.0 or ce <= 0:
        return 0.0, ce, -1.0
    edge = float(p) - ce
    if edge < float(min_edge):
        return 0.0, ce, edge
    f = edge / ((1.0 + float(fee_rate)) * (1.0 - ce))
    return max(0.0, f), ce, edge


def clamp_stake(bank, f, min_stake=1.0, max_pct=0.02, max_stake=0.0):
    stake = max(0.0, float(bank) * float(f))
    stake = max(float(min_stake), min(stake, float(bank) * float(max_pct)))
    if float(max_stake or 0) > 0:
        stake = min(stake, float(max_stake))
    return round(stake, 2)

def resolve_bankroll(u, cl, redeemed_ok, prev, pnl):
    """结算后资金归属：赎回成功→只认钱包；未赎回→钱包+待领取；查询失败→旧值+pnl"""
    try:
        if u is None:
            return round(float(prev or 0) + float(pnl), 8), "fallback_pnl"
        if redeemed_ok:
            return round(float(u), 8), "wallet_after_redeem"
        return round(float(u) + float(cl or 0), 8), "wallet_plus_claimable"
    except Exception:
        return round(float(prev or 0) + float(pnl), 8), "error_fallback"
