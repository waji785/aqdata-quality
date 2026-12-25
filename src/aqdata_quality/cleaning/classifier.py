"""Column semantics classifier.

The classifier is intentionally conservative: known names get an explicit
semantic type; unknown numeric columns fall back to DENSE and are cleaned
with a point-in-time cross-sectional median policy.
"""
from __future__ import annotations

EVENT_COLS = {
    "net_buy", "dragon_tiger_net_buy", "hot_money_net_buy",
    "dragon_tiger_total_amount", "institutional_net_buy",
    "institutional_buy_amount", "block_trade_amount", "block_trade_price",
    "earnings_announce_flag", "preannounce_flag", "dividend_announce_flag",
    "dividend_ex_date_flag", "lockup_release_flag", "index_inclusion_flag",
    "index_exclusion_flag", "suspension_resumption_flag",
    "shareholder_meeting_flag", "executive_change_flag", "macro_release_flag",
    "resumption_flag", "event_flag", "dragon_tiger_flag", "main_net",
    "main_net_inflow",
}

SNAPSHOT_COLS = {
    "rzye", "rzmre", "rzche", "rqye", "rqyl", "rqmcl", "rqchl",
    "margin_balance", "margin_buy_amount", "margin_repay_amount",
    "short_balance", "short_volume", "short_sell_volume",
    "short_repay_volume", "pledge_ratio", "pledge_count",
    "unrest_pledge", "rest_pledge", "total_share", "shares",
    "shareholder_count", "holder_num", "rating_upgrade_count",
    "rating_downgrade_count", "rating_total_count", "analyst_coverage",
}

MARKET_COLS = {
    "north_money", "south_money", "northbound_holding_ratio", "index_ret",
    "short_rate", "long_rate", "rate_change", "fx_rate", "fx_change",
    "option_implied_vol", "mkt_index_close", "value_index_close",
    "industry_index_close", "mkt_ret",
}

PRICEVOL_COLS = {
    "close", "open", "high", "low", "volume", "amount_raw",
    "preclose", "vwap", "turnover_value",
}

FLAG_COLS = {
    "ygjg_type", "preannounce_type", "market_type", "state_label",
    "regime", "is_limit_up", "is_st", "is_suspended",
}

_USAGE = {
    "EVENT": "trigger",
    "MARKET": "timing",
    "SNAPSHOT": "feature",
    "FLAG": "trigger",
    "PRICEVOL": "feature",
    "DENSE": "feature",
}

_USAGE_PREFIX = {
    "earnings_": "trigger", "preannounce": "trigger", "dividend_": "trigger",
    "lockup_": "trigger", "index_": "trigger", "suspension_": "trigger",
    "shareholder_meeting": "trigger", "executive_": "trigger",
    "dragon_tiger": "trigger", "institutional_": "trigger",
    "block_trade": "trigger", "reduction_": "trigger", "resumption_": "trigger",
    "event_": "trigger", "macro_release": "trigger", "fund_rebalance": "trigger",
    "northbound_": "timing", "margin_": "timing", "short_balance": "timing",
    "short_rate": "timing", "long_rate": "timing", "rate_change": "timing",
    "fx_": "timing", "commodity_": "timing", "bond_": "timing",
    "basis_": "timing", "cross_asset": "timing", "term_spread": "timing",
    "macro_": "timing", "etf_flow": "timing", "main_flow": "timing",
    "index_ret": "timing", "usdcnh": "timing", "shibor": "timing",
    "vol_regime": "timing",
}


def classify_column(col: str) -> str:
    """Return one of EVENT / SNAPSHOT / DENSE / FLAG / MARKET / PRICEVOL."""
    name = str(col)
    if name in PRICEVOL_COLS:
        return "PRICEVOL"
    if name in EVENT_COLS:
        return "EVENT"
    if name in SNAPSHOT_COLS:
        return "SNAPSHOT"
    if name in MARKET_COLS:
        return "MARKET"
    if name in FLAG_COLS:
        return "FLAG"
    low = name.lower()
    if low.endswith("_flag") or low.endswith("_type") or low.startswith("flag"):
        return "FLAG"
    return "DENSE"


def usage_of(col: str) -> str:
    """Return feature / trigger / timing for a raw data column."""
    return _USAGE.get(classify_column(col), "feature")


def factor_usage(name: str) -> str:
    """Return feature / trigger / timing for a factor name.

    Explicit semantic prefixes take precedence over the raw-column classifier.
    """
    text = str(name)
    for prefix, usage in _USAGE_PREFIX.items():
        if text.startswith(prefix):
            return usage
    return usage_of(text)
