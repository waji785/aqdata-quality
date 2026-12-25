import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from aqdata_quality.backends import duckdb_available, partition_summary_duckdb, scan_daily_parquet_duckdb
from aqdata_quality.contracts.contract import ContractRegistry, DatasetContract
from aqdata_quality.incremental import IncrementalQualityGate
from aqdata_quality.lineage import LineageGraph
from aqdata_quality.repair import (
    DeduplicateDateExecutor,
    RepairResult,
    RepairRunner,
    RetryQueue,
)
from aqdata_quality.reporting.dashboard import write_dashboard
from aqdata_quality.reporting.history import HistoryStore
from aqdata_quality.validators import check_daily_frame


def _daily(dates=None, close=None):
    dates = pd.to_datetime(dates or ["2026-01-05", "2026-01-06", "2026-01-07"])
    n = len(dates)
    close = close if close is not None else [10.0, 10.3, 10.6][:n]
    return pd.DataFrame({
        "Date": dates,
        "Open": [9.9, 10.1, 10.4][:n],
        "High": [10.2, 10.5, 10.7][:n],
        "Low": [9.8, 10.0, 10.3][:n],
        "Close": close,
        "PreClose": [9.9, 10.0, 10.3][:n],
        "Volume": [1000.0, 1100.0, 1200.0][:n],
        "Amount": [1e6, 1.1e6, 1.2e6][:n],
    })


class ContractTests(unittest.TestCase):
    def test_contract_roundtrip_and_registry(self):
        df = _daily()
        contract = DatasetContract.from_frame(
            df, "stock_daily", version="1.0.0",
            keys=("Date",), date_col="Date",
            required_cols=("Date", "Open", "High", "Low", "Close", "PreClose", "Volume"),
        )
        self.assertEqual(contract.validate_frame(df).status, "ok")
        roundtrip = DatasetContract.from_dict(contract.to_dict())
        self.assertEqual(roundtrip.contract_hash(), contract.contract_hash())
        self.assertEqual(roundtrip.schema_id, contract.schema_id)
        with tempfile.TemporaryDirectory() as tmp:
            reg = ContractRegistry(Path(tmp) / "contracts.json")
            reg.register(contract)
            loaded = reg.get("stock_daily")
            self.assertEqual(loaded.version, "1.0.0")
            self.assertEqual(reg.list_contracts()[0]["version"], "1.0.0")
            contract2 = DatasetContract.from_frame(df, "stock_daily", version="2.0.0")
            reg.register(contract2)
            self.assertEqual(reg.get("stock_daily").version, "2.0.0")
            self.assertEqual(reg.get("stock_daily", "1.0.0").version, "1.0.0")

    def test_contract_validation_failures(self):
        df = _daily()
        contract = DatasetContract.from_frame(
            df, "stock_daily", version="1.0.0", keys=("Date",), date_col="Date",
            required_cols=("Date", "Open", "Close"),
        )
        report = contract.validate_frame(df.drop(columns=["Close"]))
        self.assertTrue(report.fatal)
        self.assertIn("missing_required_columns", {i.check for i in report.issues})

        bad = df.copy()
        bad["Close"] = bad["Close"].astype(str)
        report = contract.validate_frame(bad)
        self.assertIn("dtype_mismatch", {i.check for i in report.issues})
        self.assertTrue(report.fatal)

        nullkey = df.copy()
        nullkey.loc[0, "Date"] = pd.NaT
        report = contract.validate_frame(nullkey)
        self.assertIn("null_primary_key", {i.check for i in report.issues})
        self.assertTrue(report.fatal)

        report = contract.validate_frame(df.assign(extra_col=1))
        self.assertEqual(report.status, "ok")
        self.assertIn("extra_columns", {i.check for i in report.issues})

    def test_contract_compatibility(self):
        df = _daily()
        old = DatasetContract.from_frame(df, "d", version="1")
        new = DatasetContract.from_frame(df.drop(columns=["Amount"]).assign(new_col=1.0), "d", version="2")
        compat = ContractRegistry(Path("/tmp/unused_contracts.json")).check_compatibility(old, new)
        self.assertFalse(compat["compatible"])
        self.assertIn("Amount", compat["removed_columns"])
        self.assertIn("new_col", compat["added_columns"])


class LineageTests(unittest.TestCase):
    def test_graph_queries_and_mermaid(self):
        g = LineageGraph()
        g.add_node("raw", "raw panel", "dataset")
        g.add_node("clean", "clean panel", "dataset")
        g.add_node("report", "report", "report")
        g.add_edge("raw", "clean", "clean_panel",
                   run_id="r1",
                   column_map={"pe_ttm": ["pe_ttm"], "_na_pe": ["pe_ttm"],
                               "eps": ["eps"]})
        g.add_edge("clean", "report", "render_report", run_id="r1",
                   columns=["pe_ttm", "_na_pe"])
        self.assertEqual(g.ancestors("report"), ["clean", "raw"])
        self.assertEqual(g.descendants("raw"), ["clean", "report"])
        col = g.column_lineage("report", "pe_ttm")
        self.assertIn(("raw", "pe_ttm"), col)
        col2 = g.column_lineage("report", "_na_pe")
        self.assertIn(("raw", "pe_ttm"), col2)
        mermaid = g.to_mermaid()
        self.assertIn("flowchart LR", mermaid)
        self.assertIn("raw", mermaid)
        with tempfile.TemporaryDirectory() as tmp:
            path = g.to_json(Path(tmp) / "lineage.json")
            data = json.loads(Path(path).read_text(encoding="utf-8"))
            roundtrip = LineageGraph.from_dict(data)
            self.assertEqual(len(roundtrip.nodes), 3)
            self.assertEqual(len(roundtrip.edges), 2)


class RepairTests(unittest.TestCase):
    def test_deduplicate_executor_and_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "000002.parquet"
            df = pd.concat([_daily(), _daily().tail(1)], ignore_index=True)
            df.to_parquet(path, index=False)
            queue = RetryQueue(root / "queue.json")
            queue.enqueue("stock_daily", "000002", "duplicate_date",
                          action="deduplicate_date", payload={"path": str(path)})
            runner = RepairRunner(
                queue,
                handlers={"deduplicate_date": DeduplicateDateExecutor()},
                audit_path=root / "repair_audit.jsonl",
                run_id="run-test",
            )
            records = runner.execute_pending()
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]["status"], "ok")
            self.assertEqual(records[0]["result"]["rows_before"], 4)
            self.assertEqual(records[0]["result"]["rows_after"], 3)
            self.assertEqual(len(pd.read_parquet(path)), 3)
            self.assertEqual(queue.pending("stock_daily"), [])
            self.assertEqual(len(runner.load_audit()), 1)

    def test_dry_run_and_unknown_handler(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "x.parquet"
            _daily().to_parquet(path, index=False)
            queue = RetryQueue(root / "queue.json")
            queue.enqueue("stock_daily", "x", "r", action="missing")
            runner = RepairRunner(queue, handlers={}, audit_path=root / "audit.jsonl")
            records = runner.execute_pending(dry_run=True)
            self.assertEqual(records[0]["status"], "skipped")
            self.assertEqual(len(queue.pending()), 1)
            records = runner.execute_pending()
            self.assertEqual(records[0]["status"], "failed")
            self.assertEqual(queue.pending(), [])


class IncrementalTests(unittest.TestCase):
    def test_incremental_watermark_and_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "state.json"
            gate = IncrementalQualityGate(state_path=state_path)
            batch1 = _daily(["2026-01-05", "2026-01-06"])
            r1 = gate.process(batch1)
            self.assertTrue(r1.accepted)
            self.assertEqual(r1.watermark_before, "")
            self.assertEqual(r1.watermark_after, "2026-01-06")
            self.assertTrue(Path(state_path).exists())

            batch_dup = _daily(["2026-01-06"])
            r2 = gate.process(batch_dup)
            self.assertFalse(r2.accepted)
            self.assertIn("duplicate_partition", {i.check for i in r2.report.issues})
            self.assertEqual(gate.state["watermark"], "2026-01-06")

            batch2 = _daily(["2026-01-07"])
            r3 = gate.process(batch2)
            self.assertTrue(r3.accepted)
            self.assertEqual(r3.watermark_after, "2026-01-07")

            gate2 = IncrementalQualityGate(state_path=state_path)
            self.assertEqual(gate2.state["watermark"], "2026-01-07")
            self.assertEqual(gate2.state["rows"], 3)

    def test_out_of_order_and_schema_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            state.write_text(json.dumps({
                "dataset": "stock_daily", "schema_id": "", "watermark": "2026-01-07",
                "seen_dates": [], "rows": 2, "updated_at": "",
            }), encoding="utf-8")
            gate = IncrementalQualityGate(state_path=state)
            r = gate.process(_daily(["2026-01-06"]))
            self.assertFalse(r.accepted)
            self.assertIn("out_of_order_partition", {i.check for i in r.report.issues})
            gate_allow = IncrementalQualityGate(state_path=state, allow_out_of_order=True)
            r2 = gate_allow.process(_daily(["2026-01-06"]))
            self.assertTrue(r2.accepted)
            self.assertEqual(r2.watermark_after, "2026-01-07")

            state2 = Path(tmp) / "state2.json"
            gate2 = IncrementalQualityGate(state_path=state2)
            self.assertTrue(gate2.process(_daily(["2026-01-05"])).accepted)
            drift = _daily(["2026-01-06"]).assign(extra=1.0)
            r3 = gate2.process(drift)
            self.assertFalse(r3.accepted)
            self.assertIn("schema_drift", {i.check for i in r3.report.issues})


class DashboardTests(unittest.TestCase):
    def test_dashboard_html(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = HistoryStore(root / "history.jsonl")
            store.append({"run_id": "r1", "status": "warn", "fatal": 0, "warnings": 2,
                          "cleaning_na_before_pct": 3.2, "cleaning_na_after_pct": 0.4,
                          "freshness_stale": 1})
            store.append({"run_id": "r2", "status": "ok", "fatal": 0, "warnings": 1,
                          "cleaning_na_before_pct": 3.0, "cleaning_na_after_pct": 0.2,
                          "freshness_stale": 0})
            html_path = write_dashboard(root / "history.jsonl", root / "dashboard.html")
            html = Path(html_path).read_text(encoding="utf-8")
            self.assertIn("<svg", html)
            self.assertIn("r1", html)
            self.assertIn("r2", html)
            empty = write_dashboard(root / "none.jsonl", root / "empty.html")
            self.assertIn("No history", Path(empty).read_text(encoding="utf-8"))

    def test_cli_dashboard(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            hist = Path(tmp) / "history.jsonl"
            HistoryStore(hist).append({
                "run_id": "r1", "status": "ok", "fatal": 0, "warnings": 1,
                "cleaning_na_before_pct": 2.0, "cleaning_na_after_pct": 0.5,
                "freshness_stale": 0,
            })
            out = Path(tmp) / "dash.html"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "dashboard",
                 "--history", str(hist), "--out", str(out)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(out.exists())


@unittest.skipUnless(duckdb_available(), "duckdb not installed")
class DuckDbTests(unittest.TestCase):
    def test_duckdb_scan_matches_pandas(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.parquet"
            df = _daily()
            df.loc[1, "High"] = 9.0
            df.loc[2, "Volume"] = -1.0
            df.to_parquet(path, index=False)
            duck = scan_daily_parquet_duckdb(str(path), code="x")
            pandas_report = check_daily_frame(df, code="x")
            self.assertEqual(duck.status, pandas_report.status)
            self.assertEqual(
                {(i.check, i.severity, i.count) for i in duck.issues},
                {(i.check, i.severity, i.count) for i in pandas_report.issues},
            )
            parts = partition_summary_duckdb(str(path))
            self.assertEqual(len(parts), 3)
            self.assertTrue(all(p["rows"] == 1 for p in parts))


class DemoP2Tests(unittest.TestCase):
    def test_demo_generates_p2_artifacts(self):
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
            for name in ("contracts.json", "lineage.json", "lineage.mmd",
                         "repair_audit.jsonl", "dashboard.html", "run_manifest.json"):
                self.assertTrue((out / name).exists(), name)
            payload = json.loads((out / "demo_report.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["contract"]["report"]["status"], "ok")
            self.assertEqual(payload["lineage"]["summary"]["nodes"], 6)
            self.assertEqual(payload["lineage"]["summary"]["edges"], 13)
            self.assertEqual(payload["repair_audit"][0]["result"]["rows_before"], 21)
            self.assertEqual(payload["repair_audit"][0]["result"]["rows_after"], 20)


if __name__ == "__main__":
    unittest.main()
