"""Minimal Python API example for aqdata_quality."""
import numpy as np
import pandas as pd

from aqdata_quality.cleaning import CleaningPolicy, ColumnPolicy, clean_panel
from aqdata_quality.validators import check_daily_frame


def main() -> None:
    dates = pd.bdate_range("2026-01-05", periods=3)
    daily = pd.DataFrame({
        "Date": dates,
        "Open": [9.9, 10.1, 10.4],
        "High": [10.2, 10.5, 10.7],
        "Low": [9.8, 10.0, 10.3],
        "Close": [10.0, 10.3, 10.6],
        "PreClose": [9.9, 10.0, 10.3],
        "Volume": [1000.0, 1100.0, 1200.0],
    })
    report = check_daily_frame(daily, code="000001")
    print("validation:", report.status)

    panel = pd.DataFrame({
        "stock_code": ["A", "B", "C"],
        "Date": dates[0],
        "close": [10.0, np.nan, 30.0],
        "net_buy": [np.nan, 0.0, 0.0],
        "pe_ttm": [np.nan, 10.0, 20.0],
        "alpha044": [np.inf, 1.0, 2.0],
    })
    policy = CleaningPolicy(
        add_na_flags=True,
        min_cross=2,
        overrides={"close": ColumnPolicy(semantic="PRICEVOL", fill="none")},
    )
    result = clean_panel(panel, policy=policy)
    print(result.report.to_table())


if __name__ == "__main__":
    main()
