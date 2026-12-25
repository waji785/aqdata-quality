import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from aqdata_quality.alerts import (
    AlertDispatcher,
    AlertRule,
    CallbackChannel,
    LogChannel,
    WebhookChannel,
    evaluate_history,
    evaluate_record,
    load_alert_rules,
)
from aqdata_quality.benchmark import available_engines, run_benchmark
from aqdata_quality.contracts.contract import ContractRegistry, DatasetContract
from aqdata_quality.contracts.migration import ContractMigrator
from aqdata_quality.orchestration import (
    ApprovalStore,
    PipelineDAG,
    PipelineRunner,
    Task,
)
from aqdata_quality.reporting.dashboard import write_dashboard
from aqdata_quality.reporting.history import HistoryStore
from aqdata_quality.reporting.schema_ui import write_schema_ui
from aqdata_quality.run import RunManifestBuilder
from aqdata_quality.storage import (
    LocalStorage,
    PartitionedParquetStore,
    S3Storage,
)
from aqdata_quality.validators.cross_source import (
    reconcile_aggregate,
    reconcile_frames,
)
from aqdata_quality.validators.statistical import detect_outliers


class FakeS3Client:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body):
        self.objects[(Bucket, Key)] = bytes(Body)

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise KeyError((Bucket, Key))
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise KeyError((Bucket, Key))
        return {"ContentLength": len(self.objects[(Bucket, Key)])}

    def list_objects_v2(self, Bucket, Prefix="", ContinuationToken=None):
        contents = [
            {"Key": key}
            for (b, key) in sorted(self.objects)
            if b == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": contents, "IsTruncated": False}

    def delete_object(self, Bucket, Key):
        self.objects.pop((Bucket, Key), None)


def _panel():
    rows = []
    for i, d in enumerate(pd.bdate_range("2026-01-05", periods=4)):
        for j, code in enumerate(["000001", "000002"]):
            rows.append({
                "Date": d,
                "stock_code": code,
                "close": 10.0 + i + j,
                "pe_ttm": 10.0 + i * 0.5 + j,
            })
    return pd.DataFrame(rows)


class StorageTests(unittest.TestCase):
    def test_local_partitioned_lake_range_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PartitionedParquetStore(LocalStorage(tmp), layout="date")
            parts = store.write(_panel(), "panel")
            self.assertEqual(len(parts), 4)
            self.assertEqual(store.stats("panel")["rows"], 8)
            manifest = Path(tmp) / "panel" / "_manifest.json"
            self.assertTrue(manifest.exists())
            out = store.read(
                "panel", start="2026-01-06", end="2026-01-07",
                columns=["Date", "stock_code", "close"],
            )
            self.assertEqual(len(out), 4)
            self.assertEqual(list(out.columns), ["Date", "stock_code", "close"])
            self.assertTrue(set(out["stock_code"]) == {"000001", "000002"})
            with self.assertRaises(FileExistsError):
                store.write(_panel(), "panel", overwrite=False)
            self.assertTrue(store.delete_partition("panel", "date=2026-01-05"))
            self.assertEqual(store.stats("panel")["partitions"], 3)

    def test_year_month_layout_and_path_guard(self):
        with tempfile.TemporaryDirectory() as tmp:
            backend = LocalStorage(tmp)
            with self.assertRaises(ValueError):
                backend.write_bytes("../escape.txt", b"x")
            store = PartitionedParquetStore(backend, layout="year_month")
            parts = store.write(_panel(), "panel_ym")
            self.assertEqual(len(parts), 1)
            self.assertTrue(parts[0].partition.startswith("year=2026/month=01"))
            out = store.read("panel_ym", start="2026-01-06", end="2026-01-07")
            self.assertEqual(len(out), 4)

    def test_s3_storage_backend_with_injected_client(self):
        client = FakeS3Client()
        backend = S3Storage("bucket", prefix="warehouse", client=client)
        store = PartitionedParquetStore(backend, layout="date")
        store.write(_panel(), "panel")
        self.assertTrue(any(k.startswith("panel/date=2026-01-05/") for k in backend.list("panel")))
        out = store.read("panel", start="2026-01-05", end="2026-01-06")
        self.assertEqual(len(out), 4)
        self.assertEqual(store.stats("panel")["partitions"], 4)
        self.assertTrue(store.delete_partition("panel", "date=2026-01-05"))
        self.assertEqual(store.stats("panel")["partitions"], 3)


class OrchestrationTests(unittest.TestCase):
    def test_dag_validation_and_order(self):
        dag = PipelineDAG([
            Task("a", lambda: 1),
            Task("b", lambda: 2, depends_on=("a",)),
            Task("c", lambda: 3, depends_on=("a",)),
            Task("d", lambda: 4, depends_on=("b", "c")),
        ])
        order = dag.topological_order()
        self.assertLess(order.index("a"), order.index("b"))
        self.assertLess(order.index("c"), order.index("d"))
        self.assertEqual(dag.roots(), ["a"])
        self.assertEqual(dag.leaves(), ["d"])
        with self.assertRaises(ValueError):
            PipelineDAG([Task("a", lambda: 1, depends_on=("b",)), Task("b", lambda: 2, depends_on=("a",))])
        with self.assertRaises(ValueError):
            PipelineDAG([Task("a", lambda: 1, depends_on=("missing",))])
        with self.assertRaises(ValueError):
            PipelineDAG([Task("a", lambda: 1), Task("a", lambda: 2)])

    def test_approval_store_persistence_and_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = ApprovalStore(root / "approvals.json", audit_path=root / "audit.jsonl")
            rec = store.request("daily", "publish")
            self.assertEqual(rec["status"], "pending")
            self.assertEqual(len(store.pending()), 1)
            store.approve("daily", "publish", "alice", "looks good")
            self.assertTrue(store.is_approved("daily", "publish"))
            reloaded = ApprovalStore(root / "approvals.json")
            self.assertTrue(reloaded.is_approved("daily", "publish"))
            self.assertTrue((root / "audit.jsonl").exists())
            self.assertGreaterEqual(len(reloaded.history()), 2)
            reloaded.reject("daily", "publish", "bob", "changed mind")
            self.assertTrue(reloaded.is_rejected("daily", "publish"))

    def test_runner_pauses_for_approval_then_resumes(self):
        calls = {"a": 0, "b": 0, "c": 0}

        def fa():
            calls["a"] += 1
            return "A"

        def fb():
            calls["b"] += 1
            return "B"

        def fc():
            calls["c"] += 1
            return "C"

        dag = PipelineDAG([
            Task("a", fa),
            Task("b", fb, depends_on=("a",), requires_approval=True),
            Task("c", fc, depends_on=("b",)),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            store = ApprovalStore(Path(tmp) / "approvals.json")
            builder = RunManifestBuilder("workflow-test")
            runner = PipelineRunner(
                dag, "daily", approvals=store, manifest_builder=builder,
                sleep_fn=lambda _: None,
            )
            r1 = runner.run(run_id="run-1")
            self.assertEqual(r1.status, "pending_approval")
            self.assertEqual(r1.pending_approvals, ["b"])
            self.assertEqual(calls, {"a": 1, "b": 0, "c": 0})
            store.approve("daily", "b", "alice", "ok")
            r2 = runner.run(run_id="run-2")
            self.assertEqual(r2.status, "ok")
            self.assertEqual(calls, {"a": 1, "b": 1, "c": 1})
            stages = [s.name for s in builder.manifest.stages]
            self.assertIn("a", stages)
            self.assertIn("b", stages)
            self.assertIn("c", stages)
            # Re-running completed workflow does not re-execute tasks.
            r3 = runner.run(run_id="run-3")
            self.assertEqual(r3.status, "ok")
            self.assertEqual(calls, {"a": 1, "b": 1, "c": 1})

    def test_retries_parallel_and_rejection(self):
        attempts = {"n": 0}

        def flaky():
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("boom")
            return "ok"

        dag = PipelineDAG([Task("flaky", flaky, max_retries=2, retry_delay=0)])
        runner = PipelineRunner(dag, sleep_fn=lambda _: None)
        result = runner.run(run_id="retry")
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.tasks[0].attempts, 3)
        self.assertEqual(attempts["n"], 3)

        with tempfile.TemporaryDirectory() as tmp:
            store = ApprovalStore(Path(tmp) / "a.json")
            dag2 = PipelineDAG([
                Task("x", lambda: 1, requires_approval=True),
                Task("y", lambda: 2, depends_on=("x",)),
            ])
            store.reject("p", "x", "alice", "no")
            r = PipelineRunner(dag2, "p", approvals=store).run()
            self.assertEqual(r.status, "failed")
            by_name = {t.name: t for t in r.tasks}
            self.assertEqual(by_name["x"].status, "rejected")
            self.assertEqual(by_name["y"].status, "blocked")
            self.assertTrue(PipelineRunner(
                PipelineDAG([Task("x", lambda: 1, requires_approval=True)]), "p2",
            ).run(auto_approve=True).status == "ok")


class StatisticalTests(unittest.TestCase):
    def test_rolling_mad_is_pit_and_detects_outlier(self):
        dates = pd.bdate_range("2026-01-05", periods=30)
        base = np.linspace(10.0, 13.0, 30) + np.sin(np.arange(30)) * 0.05
        df = pd.DataFrame({
            "Date": dates, "stock_code": "000001", "value": base,
        })
        result = detect_outliers(
            df, "value", method="mad", threshold=4.0,
            window=10, min_obs=5, date_col="Date", group_col="stock_code",
        )
        self.assertEqual(result.flagged, 0)
        mutated = df.copy()
        mutated.loc[mutated.index[-1], "value"] = 9999.0
        result2 = detect_outliers(
            mutated, "value", method="mad", threshold=4.0,
            window=10, min_obs=5, date_col="Date", group_col="stock_code",
        )
        self.assertTrue(bool(result2.flags.iloc[-1]))
        # Past flags are unaffected by a future value (PIT).
        self.assertEqual(
            result.flags.iloc[:-1].tolist(),
            result2.flags.iloc[:-1].tolist(),
        )

    def test_cross_sectional_zscore_and_iqr(self):
        df = pd.DataFrame({
            "Date": pd.to_datetime(["2026-01-05"] * 10),
            "value": [1.0, 1.1, 0.9, 1.05, 0.95, 1.02, 0.98, 1.01, 0.99, 50.0],
        })
        z = detect_outliers(df, "value", method="zscore", threshold=2.5, min_obs=5)
        self.assertEqual(z.flagged, 1)
        self.assertTrue(bool(z.flags.iloc[-1]))
        iqr = detect_outliers(df, "value", method="iqr", threshold=1.5, min_obs=5)
        self.assertEqual(iqr.flagged, 1)
        with self.assertRaises(ValueError):
            detect_outliers(df, "missing")

    def test_cross_source_reconciliation(self):
        left = pd.DataFrame({
            "Date": ["2026-01-05", "2026-01-05", "2026-01-06"],
            "code": ["000001", "000002", "000001"],
            "close": [10.0, 20.0, 11.0],
        })
        right = left.copy()
        right.loc[0, "close"] = 10.02
        ok = reconcile_frames(
            left, right, keys=["Date", "code"], value_columns=["close"],
            rel_tol=0.01,
        )
        self.assertEqual(ok.status, "ok")
        bad = reconcile_frames(
            left, right, keys=["Date", "code"], value_columns=["close"],
            rel_tol=0.001,
        )
        self.assertTrue(bad.fatal)
        self.assertEqual(bad.metrics["total_mismatches"], 1)
        self.assertAlmostEqual(bad.metrics["max_abs_diff"], 0.02, places=6)
        extra = pd.concat([right, pd.DataFrame({
            "Date": ["2026-01-07"], "code": ["000003"], "close": [5.0],
        })], ignore_index=True)
        unmatched = reconcile_frames(
            left, extra, keys=["Date", "code"], value_columns=["close"],
            abs_tol=1.0,
        )
        self.assertEqual(unmatched.status, "warn")
        self.assertEqual(unmatched.right_only, 1)

        minute = pd.DataFrame({
            "Date": ["2026-01-05", "2026-01-05", "2026-01-06"],
            "code": ["000001", "000001", "000001"],
            "volume": [600.0, 400.0, 300.0],
        })
        daily = pd.DataFrame({
            "Date": ["2026-01-05", "2026-01-06"],
            "code": ["000001", "000001"],
            "volume": [1000.0, 300.0],
        })
        agg = reconcile_aggregate(
            daily, minute, keys=["Date", "code"], value_col="volume",
            agg="sum", rel_tol=0.001,
        )
        self.assertEqual(agg.status, "ok")


class MigrationAndUiTests(unittest.TestCase):
    def _old(self):
        df = pd.DataFrame({
            "Date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
            "vol": [100, 200],
            "close": [10.0, 11.0],
            "obsolete": ["a", "b"],
        })
        return DatasetContract.from_frame(
            df, "stock_daily", version="1.0.0", keys=("Date",), date_col="Date",
            required_cols=("Date", "close"),
        )

    def test_migration_plan_and_apply(self):
        old_df = pd.DataFrame({
            "Date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
            "vol": [100, 200],
            "close": [10.0, 11.0],
            "obsolete": ["a", "b"],
        })
        old = DatasetContract.from_frame(
            old_df, "stock_daily", version="1.0.0", keys=("Date",), date_col="Date",
            required_cols=("Date", "close"),
        )
        new_df = pd.DataFrame({
            "Date": pd.to_datetime(["2026-01-05"]),
            "Volume": [100.0],
            "close": [10.0],
            "adj_factor": [1.0],
        })
        new = DatasetContract.from_frame(
            new_df, "stock_daily", version="1.0.1", keys=("Date",), date_col="Date",
            required_cols=("Date", "close"),
        )
        migrator = ContractMigrator(old, new)
        plan = migrator.plan(renames={"vol": "Volume"})
        self.assertIn("adj_factor", plan["added_columns"])
        self.assertIn("obsolete", plan["removed_columns"])
        out, report = migrator.migrate(
            old_df, renames={"vol": "Volume"},
            defaults={"adj_factor": 1.0}, allow_drop=True,
        )
        self.assertEqual(report.status, "ok")
        self.assertIn("Volume", out.columns)
        self.assertIn("adj_factor", out.columns)
        self.assertNotIn("obsolete", out.columns)
        self.assertEqual(out["adj_factor"].tolist(), [1.0, 1.0])

        out2, report2 = migrator.migrate(old_df, renames={"vol": "Volume"})
        self.assertTrue(report2.fatal)  # removed column not allowed

        with tempfile.TemporaryDirectory() as tmp:
            reg = ContractRegistry(Path(tmp) / "contracts.json")
            reg.register(old)
            reg.register(new)
            ui = write_schema_ui(Path(tmp) / "contracts.json", Path(tmp) / "ui.html")
            html = Path(ui).read_text(encoding="utf-8")
            self.assertIn("schemaSearch", html)
            self.assertIn("stock_daily", html)
            self.assertIn("adj_factor", html)
            self.assertIn("<script>", html)
            self.assertIn("registered_at", Path(tmp).joinpath("contracts.json").read_text(encoding="utf-8"))


class AlertAndDashboardTests(unittest.TestCase):
    def test_alert_rules_channels_and_dispatch(self):
        rules = [
            AlertRule.from_dict({"name": "fatal_any", "field": "fatal", "op": ">=",
                                 "threshold": 1, "severity": "critical"}),
            AlertRule.from_dict({"name": "stale", "field": "freshness_stale", "op": "truthy",
                                 "severity": "warning"}),
            AlertRule.from_dict({"name": "status", "field": "status", "op": "in",
                                 "threshold": ["fatal", "warn"]}),
        ]
        events = evaluate_record({
            "run_id": "r1", "fatal": 2, "freshness_stale": 1, "status": "fatal",
        }, rules)
        self.assertEqual({e.rule for e in events}, {"fatal_any", "stale", "status"})
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rules_path = root / "rules.json"
            rules_path.write_text(json.dumps({"alerts": [
                {"name": "fatal_any", "field": "fatal", "op": ">=", "threshold": 1}
            ]}), encoding="utf-8")
            loaded = load_alert_rules(rules_path)
            self.assertEqual(len(loaded), 1)
            log_path = root / "alerts.jsonl"
            sent = []
            dispatcher = AlertDispatcher([
                LogChannel(log_path),
                CallbackChannel(lambda e: sent.append(e.rule)),
                WebhookChannel("http://example.invalid/hook",
                               sender=lambda url, body, headers: sent.append(json.loads(body)["text"])),
            ])
            dispatches = dispatcher.dispatch(events)
            self.assertEqual(len(dispatches), 9)
            self.assertTrue(all(d["status"] == "sent" for d in dispatches))
            self.assertEqual(len(log_path.read_text(encoding="utf-8").strip().splitlines()), 3)
            self.assertIn("fatal_any", sent)
            dry = AlertDispatcher([LogChannel(root / "nope.jsonl")], dry_run=True).dispatch(events)
            self.assertTrue(all(d["status"] == "dry_run" for d in dry))
            self.assertFalse((root / "nope.jsonl").exists())

    def test_interactive_dashboard_filter(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = HistoryStore(root / "history.jsonl")
            store.append({"run_id": "r1", "status": "warn", "fatal": 0, "warnings": 2,
                          "cleaning_na_before_pct": 3.0, "cleaning_na_after_pct": 0.5,
                          "freshness_stale": 1})
            store.append({"run_id": "r2", "status": "ok", "fatal": 0, "warnings": 0,
                          "cleaning_na_before_pct": 2.0, "cleaning_na_after_pct": 0.2,
                          "freshness_stale": 0})
            html = Path(write_dashboard(root / "history.jsonl", root / "d.html")).read_text(encoding="utf-8")
            self.assertIn("historySearch", html)
            self.assertIn("historyStatus", html)
            self.assertIn("history-table", html)
            self.assertIn("<script>", html)
            self.assertIn("r1", html)
            static = Path(write_dashboard(
                root / "history.jsonl", root / "static.html", interactive=False,
            )).read_text(encoding="utf-8")
            self.assertNotIn("historySearch", static)


class BenchmarkTests(unittest.TestCase):
    def test_benchmark_available_engines(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_json = Path(tmp) / "bench.json"
            result = run_benchmark(
                files=2, rows_per_file=40, engines=available_engines(),
                out_json=out_json,
            )
            self.assertTrue(out_json.exists())
            engines = {e["engine"]: e for e in result["engines"]}
            self.assertIn("pandas", engines)
            self.assertTrue(all(e["ok"] for e in result["engines"]))
            self.assertTrue(all(e["rows"] == 80 for e in result["engines"]))
            self.assertTrue(all(e["seconds"] >= 0 for e in result["engines"]))
            data = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data["files"], 2)


class DemoP3Tests(unittest.TestCase):
    def test_demo_generates_p3_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "demo",
                 "--out-dir", str(Path(tmp) / "demo")],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=180,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            out = Path(tmp) / "demo"
            for name in ("schema_registry.html", "migration_report.json",
                         "alert_events.jsonl", "benchmark.json",
                         "lake/panel_cleaned/_manifest.json"):
                self.assertTrue((out / name).exists(), name)
            payload = json.loads((out / "demo_report.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["lake"]["stats"]["partitions"], 10)
            self.assertEqual(payload["lake"]["stats"]["rows"], 30)
            self.assertGreaterEqual(payload["outliers"]["flagged"], 1)
            self.assertEqual(payload["reconciliation"]["status"], "fatal")
            self.assertEqual(payload["reconciliation"]["metrics"]["total_mismatches"], 1)
            self.assertEqual(payload["migration"]["status"], "ok")
            self.assertIn("adj_factor", payload["migration"]["added_columns"])
            self.assertGreaterEqual(len(payload["alerts"]), 1)
            self.assertTrue(all(e["ok"] for e in payload["benchmark"]["engines"]))
            manifest = json.loads((out / "run_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["status"], "ok")
            self.assertIn("lake", [s["name"] for s in manifest["stages"]])
            self.assertIn("alerts", [s["name"] for s in manifest["stages"]])
            reg = (out / "schema_registry.html").read_text(encoding="utf-8")
            self.assertIn("stock_daily_demo", reg)
            self.assertIn("schemaSearch", reg)
            dash = (out / "dashboard.html").read_text(encoding="utf-8")
            self.assertIn("historySearch", dash)


class CliP3Tests(unittest.TestCase):
    def test_cli_approvals_schema_alerts_benchmark(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            tmp_path = Path(tmp)
            store_path = tmp_path / "approvals.json"
            ApprovalStore(store_path).request("daily", "publish")
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "approvals",
                 "--store", str(store_path), "--pipeline", "daily",
                 "--approve", "publish", "--approver", "alice", "--comment", "ok"],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(ApprovalStore(store_path).is_approved("daily", "publish"))

            reg = ContractRegistry(tmp_path / "contracts.json")
            df = _panel()
            reg.register(DatasetContract.from_frame(
                df, "panel", version="1.0.0", keys=("Date", "stock_code"),
                date_col="Date",
            ))
            ui = tmp_path / "ui.html"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "schema-ui",
                 "--registry", str(tmp_path / "contracts.json"), "--out", str(ui)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("schemaSearch", ui.read_text(encoding="utf-8"))

            hist = tmp_path / "history.jsonl"
            HistoryStore(hist).append({"run_id": "r1", "status": "fatal",
                                       "fatal": 2, "warnings": 3})
            rules = tmp_path / "rules.json"
            rules.write_text(json.dumps({"alerts": [
                {"name": "fatal_any", "field": "fatal", "op": ">=", "threshold": 1}
            ]}), encoding="utf-8")
            alert_log = tmp_path / "alerts.jsonl"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "alerts",
                 "--history", str(hist), "--rules", str(rules), "--log", str(alert_log)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("fatal_any", alert_log.read_text(encoding="utf-8") if alert_log.exists() else "fatal")

            bench = tmp_path / "bench.json"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "benchmark",
                 "--files", "1", "--rows", "20", "--engines", "pandas",
                 "--out", str(bench)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(bench.exists())


if __name__ == "__main__":
    unittest.main()
