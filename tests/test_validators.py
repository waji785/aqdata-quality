import unittest

import pandas as pd

from aqdata_quality.contracts.spec import MIN30_BARS, TICK_TDX
from aqdata_quality.validators import (
    QualityFatal,
    QualityGate,
    check_daily_frame,
    check_minute_frame,
    check_tick_frame,
)


def _daily(n=3):
    dates = pd.bdate_range("2026-01-05", periods=n)
    close = [10.0, 10.5, 11.0][:n]
    return pd.DataFrame({
        "Date": dates,
        "Open": [9.8, 10.2, 10.8][:n],
        "High": [10.2, 10.7, 11.2][:n],
        "Low": [9.7, 10.1, 10.7][:n],
        "Close": close,
        "PreClose": [9.9, 10.0, 10.5][:n],
        "Volume": [1000.0, 1100.0, 1200.0][:n],
        "Amount": [1e6, 1.1e6, 1.2e6][:n],
    })


class DailyValidatorTests(unittest.TestCase):
    def test_valid_daily(self):
        r = check_daily_frame(_daily(), code="000001")
        self.assertEqual(r.status, "ok")
        self.assertEqual(r.rows, 3)

    def test_duplicate_date_fatal(self):
        df = _daily()
        df = pd.concat([df, df.tail(1)], ignore_index=True)
        r = check_daily_frame(df)
        self.assertTrue(r.fatal)
        self.assertIn("duplicate_date", {i.check for i in r.issues})

    def test_ohlc_and_negative_volume_fatal(self):
        df = _daily()
        df.loc[1, "High"] = 9.0
        df.loc[2, "Volume"] = -1.0
        r = check_daily_frame(df)
        checks = {i.check for i in r.issues}
        self.assertIn("high_lt_low", checks)
        self.assertIn("negative_volume", checks)
        self.assertTrue(r.fatal)

    def test_extreme_return_warning_and_allowlist(self):
        df = _daily()
        df.loc[1, "PreClose"] = 5.0
        df.loc[1, "Open"] = 10.0
        df.loc[1, "Low"] = 9.8
        r = check_daily_frame(df)
        self.assertEqual(r.status, "warn")
        self.assertIn("extreme_return", {i.check for i in r.warnings})
        r2 = check_daily_frame(df, allowed_extreme_dates=["2026-01-06"])
        self.assertEqual(r2.status, "ok")

    def test_missing_required_column_fatal(self):
        df = _daily().drop(columns=["PreClose"])
        r = check_daily_frame(df)
        self.assertTrue(r.fatal)
        self.assertIn("missing_columns", {i.check for i in r.issues})

    def test_gate_enforce(self):
        gate = QualityGate()
        report = check_daily_frame(_daily().drop(columns=["Volume"]))
        with self.assertRaises(QualityFatal):
            gate.enforce(report)


def _minute30(days=3, bars_per_day=8):
    times = ["1000", "1030", "1100", "1130", "1330", "1400", "1430", "1500"]
    rows = []
    dates = pd.bdate_range("2026-01-05", periods=days)
    for d in dates:
        for t in times[:bars_per_day]:
            rows.append({
                "Date": d,
                "Time": t,
                "open": 10.0,
                "high": 10.2,
                "low": 9.8,
                "close": 10.1,
                "vol": 1000.0,
            })
    return pd.DataFrame(rows), [d.strftime("%Y-%m-%d") for d in dates]


class MinuteValidatorTests(unittest.TestCase):
    def test_valid_min30(self):
        df, days = _minute30()
        r = check_minute_frame(df, spec=MIN30_BARS, expected_dates=days, traded_dates=days)
        self.assertEqual(r.status, "ok")

    def test_partial_warning_and_severe_fatal(self):
        df, days = _minute30(days=1, bars_per_day=6)
        r = check_minute_frame(df, spec=MIN30_BARS, expected_dates=days, traded_dates=days)
        self.assertEqual(r.status, "warn")
        df2, days2 = _minute30(days=1, bars_per_day=3)
        r2 = check_minute_frame(df2, spec=MIN30_BARS, expected_dates=days2, traded_dates=days2)
        self.assertTrue(r2.fatal)

    def test_duplicate_bar_time_fatal(self):
        df, days = _minute30(days=1)
        df = pd.concat([df, df.tail(1)], ignore_index=True)
        r = check_minute_frame(df, spec=MIN30_BARS, expected_dates=days, traded_dates=days)
        self.assertTrue(r.fatal)
        self.assertIn("duplicate_bar_time", {i.check for i in r.issues})

    def test_missing_day_warning(self):
        df, days = _minute30(days=2)
        r = check_minute_frame(
            df,
            spec=MIN30_BARS,
            expected_dates=["2026-01-05", "2026-01-06", "2026-01-07"],
            traded_dates=["2026-01-05", "2026-01-06", "2026-01-07"],
        )
        self.assertEqual(r.status, "warn")
        self.assertIn("missing_minute_dates", {i.check for i in r.warnings})


class TickValidatorTests(unittest.TestCase):
    def _tick(self, days=2):
        rows = []
        for d in ["2026-01-05", "2026-01-06"][:days]:
            for code in ["000001", "000002", "000003", "000004"]:
                for i in range(30):
                    rows.append({
                        "code": code,
                        "date": d,
                        "time": "09:31:00",
                        "price": 10.0 + i * 0.01,
                        "vol": 100 + i,
                        "buyorsell": 0,
                    })
        return pd.DataFrame(rows)

    def test_missing_day_fatal(self):
        r = check_tick_frame(
            self._tick(days=2),
            ["2026-01-05", "2026-01-06", "2026-01-07"],
            universe_size=4,
        )
        self.assertTrue(r.fatal)
        self.assertIn("missing_tick_dates", {i.check for i in r.issues})

    def test_valid_tick(self):
        r = check_tick_frame(self._tick(days=2), ["2026-01-05", "2026-01-06"], universe_size=4)
        self.assertEqual(r.status, "ok")


if __name__ == "__main__":
    unittest.main()
