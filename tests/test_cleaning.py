import unittest

import numpy as np
import pandas as pd

from aqdata_quality.cleaning import (
    CleaningPolicy,
    ColumnPolicy,
    clean_all_dfs,
    clean_panel,
)


def _panel() -> pd.DataFrame:
    d1, d2 = pd.Timestamp("2026-01-05"), pd.Timestamp("2026-01-06")
    return pd.DataFrame({
        "stock_code": ["A", "B", "C", "A", "B", "C"],
        "Date": [d1, d1, d1, d2, d2, d2],
        "close": [np.nan, 10.0, 20.0, 11.0, 21.0, 31.0],
        "volume": [100.0, 200.0, 300.0, 110.0, 210.0, 310.0],
        "net_buy": [np.nan, 0.0, 0.0, 0.0, 0.0, 0.0],
        "margin_balance": [np.nan, 5.0, 7.0, 100.0, np.nan, 8.0],
        "pe_ttm": [np.nan, 10.0, 20.0, np.nan, 30.0, 40.0],
        "alpha044": [np.inf, 1.0, 2.0, 3.0, -np.inf, 4.0],
        "is_limit_up": [np.nan, 0.0, 1.0, 0.0, 1.0, 0.0],
        "mkt_ret": [0.01, np.nan, 0.01, np.nan, np.nan, np.nan],
    })


class CleaningTests(unittest.TestCase):
    def test_semantic_policies(self):
        policy = CleaningPolicy(add_na_flags=True, min_cross=2)
        result = clean_panel(_panel(), policy=policy)
        df = result.df
        # PRICEVOL is intentionally untouched.
        self.assertTrue(pd.isna(df.loc[0, "close"]))
        # EVENT / FLAG -> zero.
        self.assertEqual(df.loc[0, "net_buy"], 0.0)
        self.assertEqual(df.loc[0, "is_limit_up"], 0.0)
        # SNAPSHOT -> per-code ffill + zero fallback.
        self.assertEqual(df.loc[0, "margin_balance"], 0.0)
        self.assertEqual(df.loc[4, "margin_balance"], 5.0)
        # DENSE -> same-day cross-sectional median; 000001 missing pe_ttm.
        self.assertAlmostEqual(df.loc[0, "pe_ttm"], 15.0)
        self.assertAlmostEqual(df.loc[3, "pe_ttm"], 35.0)
        # MARKET -> same-day / date ffill.
        self.assertAlmostEqual(df.loc[1, "mkt_ret"], 0.01)
        self.assertAlmostEqual(df.loc[3, "mkt_ret"], 0.01)
        # +-inf fixed in dense columns.
        self.assertTrue(np.isfinite(df["alpha044"]).all())
        self.assertTrue(np.isfinite(df.loc[[1, 4], "alpha044"]).all())
        # Missing indicator is added for dense columns.
        self.assertIn("_na_pe_ttm", df.columns)
        self.assertEqual(float(df["_na_pe_ttm"].sum()), 2.0)
        self.assertEqual(result.report.nonfinite_fixed, 12)
        self.assertEqual(result.report.missing_after, 1)  # only pricevol close

    def test_pit_cross_median_uses_no_future(self):
        def make(future_value):
            return pd.DataFrame({
                "stock_code": ["A", "B", "C", "A", "B", "C"],
                "Date": [
                    pd.Timestamp("2026-01-05")] * 3 + [
                    pd.Timestamp("2026-01-06")] * 3,
                "pe_ttm": [np.nan, 10.0, 20.0, future_value, future_value + 1, future_value + 2],
            })
        policy = CleaningPolicy(min_cross=2)
        low = clean_panel(make(100.0), policy=policy).df
        high = clean_panel(make(9999.0), policy=policy).df
        self.assertAlmostEqual(low.loc[0, "pe_ttm"], 15.0)
        self.assertAlmostEqual(high.loc[0, "pe_ttm"], 15.0)

    def test_ffill_uses_history_only(self):
        df = pd.DataFrame({
            "stock_code": ["A", "A"],
            "Date": [pd.Timestamp("2026-01-05"), pd.Timestamp("2026-01-06")],
            "margin_balance": [123.0, np.nan],
        })
        out = clean_panel(df, policy=CleaningPolicy()).df
        self.assertEqual(out.loc[1, "margin_balance"], 123.0)

    def test_clean_all_dfs_uses_shared_cross_median(self):
        frames = {
            "A": pd.DataFrame({
                "Date": [pd.Timestamp("2026-01-05"), pd.Timestamp("2026-01-06")],
                "pe_ttm": [np.nan, 5.0],
            }),
            "B": pd.DataFrame({
                "Date": [pd.Timestamp("2026-01-05"), pd.Timestamp("2026-01-06")],
                "pe_ttm": [10.0, 20.0],
            }),
            "C": pd.DataFrame({
                "Date": [pd.Timestamp("2026-01-05"), pd.Timestamp("2026-01-06")],
                "pe_ttm": [20.0, 30.0],
            }),
        }
        original = frames["A"].copy()
        result = clean_all_dfs(frames, policy=CleaningPolicy(min_cross=2))
        self.assertAlmostEqual(result.frames["A"].loc[0, "pe_ttm"], 15.0)
        self.assertEqual(result.report.rows, 6)
        self.assertEqual(result.report.missing_after, 0)
        # Input frames are not mutated.
        self.assertTrue(pd.isna(original.loc[0, "pe_ttm"]))

    def test_custom_policy_and_invalid_fill(self):
        policy = CleaningPolicy(overrides={"pe_ttm": ColumnPolicy(fill="ffill_zero")})
        result = clean_panel(_panel(), policy=policy)
        pe_stat = next(s for s in result.report.per_column if s.column == "pe_ttm")
        self.assertIn("ffill", pe_stat.method)
        with self.assertRaises(ValueError):
            CleaningPolicy(overrides={"pe_ttm": ColumnPolicy(fill="nonsense")}).resolve("pe_ttm")

    def test_missing_date_column_raises_value_error(self):
        with self.assertRaises(ValueError):
            clean_panel(pd.DataFrame({"stock_code": ["A"], "pe_ttm": [1.0]}))


if __name__ == "__main__":
    unittest.main()
