import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from aqdata_quality.adapters import LocalParquetAdapter
from aqdata_quality.contracts.rules import RuleConfig
from aqdata_quality.joins import asof_join, bitemporal_asof_join, interval_join
from aqdata_quality.reporting.history import HistoryStore, sparkline_svg
from aqdata_quality.run import RunManifestBuilder, sha256_file
from aqdata_quality.validators import (
    QualityGate,
    check_daily_frame,
    polars_available,
    scan_daily_parquet,
)


def _daily():
    dates = pd.bdate_range("2026-01-05", periods=3)
    return pd.DataFrame({
        "Date": dates,
        "Open": [9.9, 10.1, 10.4],
        "High": [10.2, 10.5, 10.7],
        "Low": [9.8, 10.0, 10.3],
        "Close": [10.0, 10.3, 10.6],
        "PreClose": [9.9, 10.0, 10.3],
        "Volume": [1000.0, 1100.0, 1200.0],
        "Amount": [1e6, 1.1e6, 1.2e6],
    })


class RuleConfigTests(unittest.TestCase):
    def _extreme(self):
        df = _daily()
        df.loc[1, "PreClose"] = 5.0
        df.loc[1, "Open"] = 10.0
        df.loc[1, "Low"] = 9.8
        return df

    def test_severity_downgrade(self):
        df = self._extreme()
        self.assertEqual(check_daily_frame(df).status, "warn")
        rules = RuleConfig.from_dict({"rules": {"extreme_return": {"severity": "info"}}})
        report = check_daily_frame(df, rules=rules)
        self.assertEqual(report.status, "ok")
        issue = next(i for i in report.issues if i.check == "extreme_return")
        self.assertEqual(issue.severity, "info")

    def test_disable_rule(self):
        rules = RuleConfig.from_dict({"rules": {"extreme_return": {"enabled": False}}})
        report = check_daily_frame(self._extreme(), rules=rules)
        self.assertNotIn("extreme_return", {i.check for i in report.issues})

    def test_gate_carries_rules(self):
        gate = QualityGate(rules=RuleConfig.from_dict(
            {"rules": {"extreme_return": {"severity": "info"}}}
        ))
        report = gate.validate_daily(self._extreme())
        self.assertEqual(report.status, "ok")
        self.assertIn("info", {i.severity for i in report.issues})

    def test_invalid_severity(self):
        with self.assertRaises(ValueError):
            RuleConfig.from_dict({"rules": {"x": {"severity": "loud"}}})


class BitemporalTests(unittest.TestCase):
    def test_financial_revision_is_visible_only_when_known(self):
        left = pd.DataFrame({
            "stock_code": ["000001"] * 5,
            "Date": ["2026-02-01", "2026-03-15", "2026-04-15", "2026-05-15", "2026-07-01"],
        })
        right = pd.DataFrame([
            {"stock_code": "000001", "effective_date": "2025-12-30",
             "known_at": "2026-03-31", "eps": 1.00},
            {"stock_code": "000001", "effective_date": "2025-12-30",
             "known_at": "2026-04-30", "eps": 1.10},
            {"stock_code": "000001", "effective_date": "2025-12-30",
             "known_at": "2026-06-30", "eps": 1.15},
        ])
        out = bitemporal_asof_join(
            left, right, left_time="Date",
            effective_col="effective_date", known_col="known_at", by="stock_code",
        )
        eps = out["eps"].tolist()
        self.assertTrue(np.isnan(eps[0]))
        self.assertTrue(np.isnan(eps[1]))
        self.assertEqual(eps[2], 1.00)
        self.assertEqual(eps[3], 1.10)
        self.assertEqual(eps[4], 1.15)
        # Original left order and row count are preserved.
        self.assertEqual(out["Date"].tolist(), left["Date"].tolist())

    def test_two_stocks_do_not_cross_match(self):
        left = pd.DataFrame({"stock_code": ["A", "B"], "Date": ["2026-01-10", "2026-01-10"]})
        right = pd.DataFrame([
            {"stock_code": "A", "effective_date": "2026-01-01", "known_at": "2026-01-02", "v": 1},
            {"stock_code": "B", "effective_date": "2026-01-01", "known_at": "2026-01-12", "v": 2},
        ])
        out = bitemporal_asof_join(
            left, right, left_time="Date", effective_col="effective_date",
            known_col="known_at", by="stock_code",
        )
        self.assertEqual(out.loc[0, "v"], 1)
        self.assertTrue(np.isnan(out.loc[1, "v"]))

    def test_asof_join_backward(self):
        left = pd.DataFrame({"Date": pd.to_datetime(["2026-01-02", "2026-01-05", "2026-01-08"])})
        right = pd.DataFrame({
            "effective": pd.to_datetime(["2026-01-01", "2026-01-04", "2026-01-07"]),
            "v": [10, 20, 30],
        })
        out = asof_join(left, right, left_on="Date", right_on="effective")
        self.assertEqual(out["v"].tolist(), [10, 20, 30])

    def test_interval_join_membership(self):
        left = pd.DataFrame({
            "stock_code": ["A", "A", "A"],
            "Date": pd.to_datetime(["2019-01-01", "2021-06-01", "2023-01-01"]),
        })
        right = pd.DataFrame([
            {"stock_code": "A", "in_date": "2015-01-01", "out_date": "2021-12-10", "industry": "old"},
            {"stock_code": "A", "in_date": "2021-12-10", "out_date": None, "industry": "new"},
        ])
        out = interval_join(
            left, right, left_time="Date", start_col="in_date", end_col="out_date", by="stock_code"
        )
        self.assertEqual(out["industry"].tolist(), ["old", "old", "new"])


class ManifestHistoryTests(unittest.TestCase):
    def test_manifest_stages_artifacts_and_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "artifact.txt"
            data.write_text("hello", encoding="utf-8")
            builder = RunManifestBuilder("test")
            with builder.stage("load") as stage:
                stage.summary["rows"] = 1
            rec = builder.record_stage("extra", status="warn", summary={"x": 2})
            self.assertEqual(rec.status, "warn")
            art = builder.add_artifact("artifact", data, "text", rows=1)
            self.assertEqual(art.bytes, 5)
            self.assertEqual(art.sha256, hashlib.sha256(b"hello").hexdigest())
            manifest_path = builder.write(root / "manifest.json", root / "run_history.jsonl")
            payload = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(len(payload["stages"]), 2)
            self.assertEqual(sha256_file(data), art.sha256)
            self.assertEqual(len((root / "run_history.jsonl").read_text().splitlines()), 1)

    def test_manifest_failure_state(self):
        builder = RunManifestBuilder("test")
        with self.assertRaises(RuntimeError):
            with builder.stage("boom"):
                raise RuntimeError("bad")
        m = builder.finish()
        self.assertEqual(m.status, "failed")
        self.assertEqual(m.stages[0].status, "failed")

    def test_history_store_and_svg(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = HistoryStore(Path(tmp) / "history.jsonl")
            store.append({"run_id": "r1", "cleaning_na_after_pct": 1.2})
            store.append({"run_id": "r2", "cleaning_na_after_pct": 0.8})
            records = store.load()
            self.assertEqual(len(records), 2)
            self.assertEqual(store.load(limit=1)[0]["run_id"], "r2")
            svg = sparkline_svg([1.2, 0.8], ["r1", "r2"], title="NA after")
            self.assertIn("<svg", svg)
            self.assertIn("<polyline", svg)
            self.assertEqual(sparkline_svg([None, float("nan")]), "")


class AdapterTests(unittest.TestCase):
    def test_daily_adapter_maps_vendor_columns_and_reads_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "daily").mkdir()
            pd.DataFrame({
                "trade_date": ["20260105", "20260106"],
                "ts_code": ["000001.SZ", "000001.SZ"],
                "open": [9.9, 10.1],
                "high": [10.2, 10.5],
                "low": [9.8, 10.0],
                "close": [10.0, 10.3],
                "pre_close": [9.9, 10.0],
                "vol": [1000.0, 1100.0],
                "amount": [1e6, 1.1e6],
            }).to_parquet(root / "daily" / "000001.parquet", index=False)
            adapter = LocalParquetAdapter(root)
            df = adapter.read_daily("000001")
            self.assertIn("Date", df.columns)
            self.assertIn("PreClose", df.columns)
            self.assertIn("Volume", df.columns)
            self.assertEqual(adapter.list_daily_codes(), ["000001"])
            frames = adapter.read_daily_dir()
            self.assertEqual(list(frames), ["000001"])
            with self.assertRaises(FileNotFoundError):
                adapter.read_daily("999999")


@unittest.skipUnless(polars_available(), "polars not installed")
class FastScanTests(unittest.TestCase):
    def test_fast_scan_matches_pandas_validator(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.parquet"
            df = _daily()
            df.loc[1, "High"] = 9.0
            df.to_parquet(path, index=False)
            polars_report = scan_daily_parquet(str(path), code="x")
            pandas_report = check_daily_frame(df, code="x")
            self.assertEqual(polars_report.status, pandas_report.status)
            self.assertEqual(
                {(i.check, i.severity, i.count) for i in polars_report.issues},
                {(i.check, i.severity, i.count) for i in pandas_report.issues},
            )

    def test_fast_scan_missing_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.parquet"
            _daily().drop(columns=["PreClose"]).to_parquet(path, index=False)
            report = scan_daily_parquet(str(path), code="x")
            self.assertTrue(report.fatal)
            self.assertIn("missing_columns", {i.check for i in report.issues})


class DemoP1Tests(unittest.TestCase):
    def test_demo_contains_p1_outputs(self):
        import os
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "demo",
                 "--out-dir", str(Path(tmp) / "demo")],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = Path(tmp) / "demo"
            payload = json.loads((out / "demo_report.json").read_text(encoding="utf-8"))
            eps = [r["eps"] for r in payload["bitemporal"]]
            self.assertEqual(eps, [None, None, 1.0, 1.1, 1.15])
            self.assertEqual(payload["rule_config_demo"], {
                "default_status": "warn", "configured_status": "ok",
            })
            self.assertTrue((out / "run_manifest.json").exists())
            self.assertTrue((out / "history.jsonl").exists())
            self.assertIn("<svg", (out / "demo_report.html").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
