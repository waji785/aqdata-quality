import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

import pandas as pd

from aqdata_quality.alerts import (
    AlertEvent,
    CallbackChannel,
    DurableAlertDispatcher,
    LogChannel,
)
from aqdata_quality.benchmark import run_benchmark
from aqdata_quality.contracts.contract import ContractRegistry, DatasetContract
from aqdata_quality.reporting.schema_ui import write_schema_ui
from aqdata_quality.service import (
    CronExpression,
    JobService,
    JobStore,
    ScheduleSpec,
    SchedulerRunner,
    default_service,
    load_schedules,
    make_api_server,
    render_airflow_dag,
    render_crontab,
    render_kubernetes_cronjob,
)
from aqdata_quality.storage import (
    LakeCatalog,
    LocalStorage,
    PartitionedParquetStore,
)
from aqdata_quality.validators import detect_outliers, reconcile_multi


def _daily(dates=None):
    dates = pd.to_datetime(dates or ["2026-01-05", "2026-01-06", "2026-01-07"])
    n = len(dates)
    return pd.DataFrame({
        "Date": dates,
        "Open": [9.9, 10.1, 10.4][:n],
        "High": [10.2, 10.5, 10.7][:n],
        "Low": [9.8, 10.0, 10.3][:n],
        "Close": [10.0, 10.3, 10.6][:n],
        "PreClose": [9.9, 10.0, 10.3][:n],
        "Volume": [1000.0, 1100.0, 1200.0][:n],
        "Amount": [1e6, 1.1e6, 1.2e6][:n],
    })


def _event(name="fatal_any"):
    return AlertEvent(
        rule=name, severity="critical", message="boom", field="fatal",
        value=2, threshold=1, run_id="r1", timestamp="2026-01-01 00:00:00",
    )


class JobServiceTests(unittest.TestCase):
    def test_job_service_priority_persistence_and_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            store_path = Path(tmp) / "jobs.json"
            service = JobService(JobStore(store_path))
            calls = []
            service.register("echo", lambda p: calls.append(p["x"]) or {"x": p["x"]})
            service.register("boom", lambda p: 1 / 0)
            low = service.submit("echo", {"x": "low"}, priority=1)
            high = service.submit("echo", {"x": "high"}, priority=5)
            bad = service.submit("boom", {})
            results = service.run_pending()
            self.assertEqual(calls, ["high", "low"])
            self.assertTrue(all(j.status == "ok" for j in results if j.kind == "echo"))
            self.assertEqual(results[-1].status, "failed")
            self.assertIn("ZeroDivisionError", results[-1].error)
            reloaded = JobService(JobStore(store_path))
            self.assertEqual(len(reloaded.jobs), 3)
            self.assertEqual(reloaded.get(high.id).result, {"x": "high"})
            self.assertEqual(reloaded.stats()["total"], 3)
            with self.assertRaises(ValueError):
                reloaded.submit("unknown", {})

    def test_default_service_allowed_roots_and_handlers(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_path = root / "daily.parquet"
            _daily().to_parquet(data_path, index=False)
            service = default_service(
                store_path=root / "jobs.json", allowed_roots=[root],
            )
            job = service.submit("validate", {
                "path": str(data_path), "dataset": "stock_daily",
                "engine": "pandas",
            })
            done = service.run_job(job.id)
            self.assertEqual(done.status, "ok", done.error)
            self.assertEqual(done.result["rows"], 3)
            bench = service.run_job(service.submit("benchmark", {
                "files": 1, "rows": 20, "engines": ["pandas"],
            }).id)
            self.assertEqual(bench.status, "ok", bench.error)
            with tempfile.TemporaryDirectory() as other:
                outside = Path(other) / "x.parquet"
                _daily().to_parquet(outside, index=False)
                bad = service.run_job(service.submit("validate", {
                    "path": str(outside), "dataset": "stock_daily",
                    "engine": "pandas",
                }).id)
                self.assertEqual(bad.status, "failed")
                self.assertIn("PermissionError", bad.error)

    def test_http_api_health_auth_and_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data_path = root / "daily.parquet"
            _daily().to_parquet(data_path, index=False)
            service = default_service(store_path=root / "jobs.json", allowed_roots=[root])
            server = make_api_server(service, host="127.0.0.1", port=0, api_token="secret")
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            try:
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(base + "/health", timeout=5)
                self.assertEqual(ctx.exception.code, 401)

                def request(path, method="GET", payload=None, token="secret"):
                    data = None if payload is None else json.dumps(payload).encode("utf-8")
                    headers = {"X-API-Key": token} if token else {}
                    if data is not None:
                        headers["Content-Type"] = "application/json"
                    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
                    with urllib.request.urlopen(req, timeout=10) as resp:
                        return json.loads(resp.read().decode("utf-8"))

                health = request("/health")
                self.assertEqual(health["status"], "ok")
                job = request("/jobs", "POST", {
                    "kind": "validate",
                    "params": {"path": str(data_path), "dataset": "stock_daily",
                               "engine": "pandas"},
                })
                self.assertEqual(job["status"], "ok")
                self.assertEqual(job["result"]["rows"], 3)
                fetched = request("/jobs/" + job["id"])
                self.assertEqual(fetched["id"], job["id"])
                listed = request("/jobs?status=ok")
                self.assertEqual(len(listed["jobs"]), 1)
                queued = request("/jobs", "POST", {
                    "kind": "benchmark",
                    "params": {"files": 1, "rows": 10, "engines": ["pandas"]},
                    "run": False,
                })
                self.assertEqual(queued["status"], "queued")
                ran = request("/jobs/run-pending", "POST", {})
                self.assertEqual(ran["jobs"][0]["status"], "ok")
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    request("/jobs", "POST", {"kind": "nope"})
                self.assertEqual(ctx.exception.code, 400)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        self.specs = [
            ScheduleSpec(
                name="daily_update",
                cron="*/15 9-16 * * 1-5",
                command="aqdq run daily_update",
                description="every 15 min during weekday market hours",
            ),
            ScheduleSpec(
                name="weekly_audit",
                cron="0 18 * * 0",
                command="aqdq run weekly_audit",
            ),
        ]

    def test_cron_matching_and_next_run(self):
        cron = CronExpression("*/15 9-16 * * 1-5")
        self.assertTrue(cron.matches(datetime(2026, 1, 5, 9, 30)))   # Monday
        self.assertFalse(cron.matches(datetime(2026, 1, 5, 9, 31)))
        self.assertFalse(cron.matches(datetime(2026, 1, 4, 9, 30)))  # Sunday
        self.assertTrue(CronExpression("0 18 * * 0").matches(datetime(2026, 1, 4, 18, 0)))
        self.assertTrue(CronExpression("0 18 * * 7").matches(datetime(2026, 1, 4, 18, 0)))
        nxt = cron.next_run(datetime(2026, 1, 5, 9, 31))
        self.assertEqual(nxt, datetime(2026, 1, 5, 9, 45))
        with self.assertRaises(ValueError):
            CronExpression("bad cron")
        with self.assertRaises(ValueError):
            CronExpression("60 * * * *")

    def test_scheduler_runner_due_once_and_audit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            calls = []
            runner = SchedulerRunner(
                self.specs,
                handlers={"daily_update": lambda s: calls.append(s.name) or "ok"},
                state_path=root / "scheduler_state.json",
                audit_path=root / "scheduler_audit.jsonl",
            )
            now = datetime(2026, 1, 5, 9, 30)
            due = runner.run_due(now)
            self.assertEqual(len(due), 1)
            self.assertEqual(due[0]["schedule"], "daily_update")
            self.assertEqual(calls, ["daily_update"])
            self.assertEqual(runner.run_due(now), [])  # same minute does not rerun
            runner2 = SchedulerRunner(
                self.specs, handlers={"daily_update": lambda s: None},
                state_path=root / "scheduler_state.json",
                audit_path=root / "scheduler_audit.jsonl",
            )
            self.assertEqual(runner2.run_due(now), [])
            dry = runner2.run_due(datetime(2026, 1, 5, 9, 45), dry_run=True)
            self.assertEqual(dry[0]["status"], "dry_run")
            self.assertTrue((root / "scheduler_audit.jsonl").exists())

    def test_external_scheduler_renders_and_loader(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "schedules.json"
            path.write_text(json.dumps({
                "schedules": [
                    {"name": "daily_update", "cron": "0 17 * * 1-5",
                     "command": "aqdq run daily_update"},
                ]
            }), encoding="utf-8")
            loaded = load_schedules(path)
            self.assertEqual(len(loaded), 1)
        crontab = render_crontab(self.specs)
        self.assertIn("*/15 9-16 * * 1-5 aqdq run daily_update", crontab)
        k8s = render_kubernetes_cronjob(
            self.specs[0], name="daily-update", image="aq:latest", namespace="data",
        )
        self.assertIn("apiVersion: batch/v1", k8s)
        self.assertIn("kind: CronJob", k8s)
        self.assertIn("schedule: \"*/15 9-16 * * 1-5\"", k8s)
        self.assertIn('image: "aq:latest"', k8s)
        airflow = render_airflow_dag(self.specs, dag_id="aq_demo")
        self.assertIn("from airflow import DAG", airflow)
        self.assertIn("daily_update = BashOperator", airflow)
        self.assertIn("aqdq run daily_update", airflow)


class DurableAlertTests(unittest.TestCase):
    def test_retry_until_success_and_persistence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attempts = {"n": 0, "sent": 0}

            def flaky(event):
                attempts["n"] += 1
                if attempts["n"] < 3:
                    raise RuntimeError("temporary failure")
                attempts["sent"] += 1

            state = root / "alerts_state.json"
            dispatcher = DurableAlertDispatcher(
                [CallbackChannel(flaky)], state, max_attempts=3, base_delay=0.0,
            )
            out = dispatcher.dispatch([_event()])
            self.assertEqual(out[0]["status"], "pending")
            self.assertEqual(out[0]["attempts"], 1)
            self.assertEqual(len(dispatcher.pending()), 1)
            reloaded = DurableAlertDispatcher(
                [CallbackChannel(flaky)], state, max_attempts=3, base_delay=0.0,
            )
            self.assertEqual(len(reloaded.pending()), 1)
            reloaded.retry_pending()
            self.assertEqual(len(reloaded.pending()), 1)
            reloaded.retry_pending()
            self.assertEqual(reloaded.pending(), [])
            self.assertEqual(attempts["sent"], 1)

    def test_dead_letter_and_backoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            clock = {"t": 1000.0}
            sends = []

            def fail(event):
                sends.append(event.rule)
                raise RuntimeError("down")

            dispatcher = DurableAlertDispatcher(
                [CallbackChannel(fail)], root / "state.json",
                max_attempts=2, base_delay=10.0, now_fn=lambda: clock["t"],
            )
            out = dispatcher.dispatch([_event()])
            self.assertEqual(out[0]["status"], "pending")
            self.assertEqual(dispatcher.retry_pending(), [])  # backoff not elapsed
            clock["t"] += 10.0
            second = dispatcher.retry_pending()
            self.assertEqual(second[0]["status"], "dead_letter")
            self.assertEqual(len(sends), 2)
            self.assertEqual(len(dispatcher.dead_letters()), 1)
            self.assertEqual(dispatcher.pending(), [])
            reloaded = DurableAlertDispatcher(
                [CallbackChannel(fail)], root / "state.json", max_attempts=2,
            )
            self.assertEqual(len(reloaded.dead_letters()), 1)
            self.assertEqual(reloaded.retry_pending(), [])

    def test_dry_run_and_log_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log = root / "alerts.jsonl"
            dry = DurableAlertDispatcher(
                [LogChannel(log)], root / "state.json", dry_run=True,
            )
            out = dry.dispatch([_event()])
            self.assertEqual(out[0]["status"], "dry_run")
            self.assertFalse((root / "state.json").exists())
            self.assertFalse(log.exists())
            real = DurableAlertDispatcher(
                [LogChannel(log)], root / "state.json", max_attempts=1,
            )
            out2 = real.dispatch([_event()])
            self.assertEqual(out2[0]["status"], "sent")
            self.assertEqual(len(log.read_text(encoding="utf-8").strip().splitlines()), 1)


class NeutralAndMultiSourceTests(unittest.TestCase):
    def test_sector_neutral_outliers(self):
        rows = []
        for i in range(10):
            rows.append({"Date": "2026-01-05", "sector": "A", "value": 10.0 + i * 0.1})
            rows.append({"Date": "2026-01-05", "sector": "B", "value": 100.0 + i * 0.1})
        rows.append({"Date": "2026-01-05", "sector": "A", "value": 500.0})
        df = pd.DataFrame(rows)
        result = detect_outliers(
            df, "value", method="mad", threshold=4.0, min_obs=5,
            sector_col="sector",
        )
        self.assertEqual(result.flagged, 1)
        self.assertTrue(bool(result.flags.iloc[-1]))
        self.assertTrue(result.details["sector_neutral"])
        self.assertIn("A", result.details["samples"][0]["group"])

    def test_size_bucket_neutral_outliers(self):
        rows = []
        for i in range(10):
            rows.append({"Date": "2026-01-05", "size": float(i + 1),
                         "value": 10.0 + i * 0.1})
            rows.append({"Date": "2026-01-05", "size": float(100 + i),
                         "value": 100.0 + i * 0.1})
        rows.append({"Date": "2026-01-05", "size": 150.0, "value": 1000.0})
        df = pd.DataFrame(rows)
        result = detect_outliers(
            df, "value", method="mad", threshold=4.0, min_obs=5,
            size_col="size", size_buckets=2,
        )
        self.assertTrue(result.details["size_neutral"])
        self.assertTrue(bool(result.flags.iloc[-1]))
        self.assertEqual(result.flagged, 1)

    def test_multi_vendor_outlier_and_quorum_failure(self):
        primary = pd.DataFrame({
            "Date": ["2026-01-05", "2026-01-05"],
            "code": ["000001", "000002"],
            "close": [10.0, 20.0],
        })
        v1 = primary.copy()
        v2 = primary.copy()
        v2.loc[0, "close"] = 10.5
        report = reconcile_multi(
            primary, {"vendor_1": v1, "vendor_2": v2},
            keys=["Date", "code"], value_columns=["close"],
            rel_tol=0.01, min_agreement=2,
        )
        self.assertEqual(report.status, "fatal")
        self.assertEqual(report.vendor_reports["vendor_1"].status, "ok")
        self.assertEqual(report.vendor_reports["vendor_2"].status, "fatal")
        self.assertEqual(report.metrics["quorum_failures"], 0)
        self.assertGreater(report.metrics["deviation_count_vendor_2_close"], 0)

        p = pd.DataFrame({"Date": ["2026-01-05"], "code": ["000001"], "close": [10.0]})
        a = pd.DataFrame({"Date": ["2026-01-05"], "code": ["000001"], "close": [20.0]})
        b = pd.DataFrame({"Date": ["2026-01-05"], "code": ["000001"], "close": [100.0]})
        quorum = reconcile_multi(
            p, {"a": a, "b": b}, keys=["Date", "code"], value_columns=["close"],
            rel_tol=0.0, min_agreement=2,
        )
        self.assertTrue(quorum.fatal)
        self.assertEqual(quorum.metrics["quorum_failures"], 1)
        self.assertIn("quorum_not_met", [i.check for i in quorum.issues])


class LakeCatalogTests(unittest.TestCase):
    def test_snapshots_time_travel_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = PartitionedParquetStore(
                LocalStorage(tmp), layout="date", immutable_versions=True,
            )
            df1 = pd.DataFrame({
                "Date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
                "code": ["000001", "000001"],
                "value": [1.0, 1.0],
            })
            store.write(df1, "prices")
            catalog = LakeCatalog(store.backend)
            s1 = catalog.commit("prices", store, operation="initial_write")
            self.assertEqual(s1.version, 1)
            self.assertEqual(s1.parent, "")
            self.assertEqual(s1.rows, 2)

            df2 = df1.copy()
            df2["value"] = [2.0, 2.0]
            store.write(df2, "prices")
            s2 = catalog.commit("prices", store, operation="overwrite")
            self.assertEqual(s2.version, 2)
            self.assertEqual(s2.parent, s1.snapshot_id)
            self.assertEqual(len(catalog.history("prices")), 2)
            self.assertEqual(catalog.current("prices").version, 2)
            self.assertEqual(catalog.tables()[0]["versions"], 2)

            current = catalog.read_snapshot("prices", store)
            self.assertEqual(current["value"].tolist(), [2.0, 2.0])
            old = catalog.read_snapshot("prices", store, 1)
            self.assertEqual(old["value"].tolist(), [1.0, 1.0])
            old_files = {
                p.path for p in store.list_partitions("prices")
            }
            # Both snapshot generations coexist as immutable files.
            self.assertGreaterEqual(len(store.backend.list("prices/date=2026-01-05")), 2)

            rolled = catalog.rollback("prices", 1)
            self.assertEqual(rolled.version, 1)
            self.assertEqual(catalog.current("prices").version, 1)
            after = catalog.read_snapshot("prices", store)
            self.assertEqual(after["value"].tolist(), [1.0, 1.0])
            with self.assertRaises(KeyError):
                catalog.get_snapshot("prices", 99)


class BenchmarkAndUiP4Tests(unittest.TestCase):
    def test_benchmark_memory_profile_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "bench.json"
            result = run_benchmark(
                files=1, rows_per_file=30, engines=["pandas"],
                out_json=out, profile_memory=True,
            )
            row = result["engines"][0]
            self.assertEqual(row["engine"], "pandas")
            self.assertIsNotNone(row["peak_memory_mb"])
            self.assertGreaterEqual(row["peak_memory_mb"], 0.0)
            self.assertEqual(row["relative_to_pandas"], 1.0)
            self.assertEqual(result["summary"]["fastest"], "pandas")
            self.assertTrue(result["summary"]["profile_memory"])
            no_mem = run_benchmark(
                files=1, rows_per_file=10, engines=["pandas"], profile_memory=False,
            )
            self.assertIsNone(no_mem["engines"][0]["peak_memory_mb"])
            self.assertFalse(no_mem["summary"]["profile_memory"])

    def test_schema_ui_owner_and_column_diff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            reg = ContractRegistry(root / "contracts.json")
            df1 = _daily()
            c1 = DatasetContract.from_frame(
                df1, "stock_daily", version="1.0.0", keys=("Date",), date_col="Date",
                owner="data-platform", column_owners={"Close": "market-data"},
            )
            c2 = DatasetContract.from_frame(
                df1.assign(adj_factor=1.0), "stock_daily", version="1.0.1",
                keys=("Date",), date_col="Date", owner="data-platform",
                column_owners={"adj_factor": "market-data"},
            )
            c3 = DatasetContract.from_frame(
                df1.drop(columns=["Amount"]), "stock_daily", version="1.1.0",
                keys=("Date",), date_col="Date", owner="quant-team",
            )
            reg.register(c1)
            reg.register(c2)
            reg.register(c3)
            self.assertEqual(reg.get("stock_daily", "1.0.0").owner, "data-platform")
            close_spec = next(c for c in reg.get("stock_daily", "1.0.0").columns if c.name == "Close")
            self.assertEqual(close_spec.owner, "market-data")
            ui = write_schema_ui(root / "contracts.json", root / "ui.html")
            html = Path(ui).read_text(encoding="utf-8")
            self.assertIn("ownerFilter", html)
            self.assertIn("data-owner=\"data-platform\"", html)
            self.assertIn("data-owner=\"quant-team\"", html)
            self.assertIn("owner-label", html)
            self.assertIn("diff-add", html)
            self.assertIn("adj_factor", html)
            self.assertIn("diff-remove", html)
            self.assertIn("Amount", html)
            self.assertIn("breaking", html)


class CliP4AndDemoTests(unittest.TestCase):
    def test_cli_scheduler_alerts_durable(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            env = os.environ.copy()
            env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
            tmp_path = Path(tmp)
            schedules = tmp_path / "schedules.json"
            schedules.write_text(json.dumps({"schedules": [
                {"name": "daily_update", "cron": "0 17 * * 1-5",
                 "command": "aqdq run daily_update"},
            ]}), encoding="utf-8")
            out = tmp_path / "cron.txt"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "scheduler",
                 "--config", str(schedules), "--format", "crontab",
                 "--out", str(out)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("0 17 * * 1-5 aqdq run daily_update",
                          out.read_text(encoding="utf-8"))

            from aqdata_quality.reporting.history import HistoryStore
            hist = tmp_path / "history.jsonl"
            HistoryStore(hist).append({"run_id": "r1", "status": "fatal", "fatal": 2})
            rules = tmp_path / "rules.json"
            rules.write_text(json.dumps({"alerts": [
                {"name": "fatal_any", "field": "fatal", "op": ">=", "threshold": 1}
            ]}), encoding="utf-8")
            state = tmp_path / "alert_state.json"
            log = tmp_path / "alerts.jsonl"
            proc = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "alerts",
                 "--history", str(hist), "--rules", str(rules),
                 "--log", str(log), "--state", str(state), "--max-attempts", "2"],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(state.exists())
            self.assertIn("sent", proc.stdout)
            proc2 = subprocess.run(
                [sys.executable, "-m", "aqdata_quality", "alerts",
                 "--state", str(state), "--retry-pending", "--log", str(log)],
                cwd=str(root), env=env, capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertIn("dead_letters", proc2.stdout)

    def test_demo_generates_p4_outputs(self):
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
            for name in ("lake/_catalog.json", "alert_state.json",
                         "schema_registry.html", "benchmark.json"):
                self.assertTrue((out / name).exists(), name)
            payload = json.loads((out / "demo_report.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["contract"]["owner"], "data-platform")
            self.assertEqual(len(payload["lake"]["snapshots"]), 2)
            self.assertEqual(payload["lake"]["time_travel_v1_rows"], 30)
            self.assertEqual(payload["lake"]["rolled_back_version"], 1)
            self.assertEqual(payload["lake"]["current_rows_after_rollback"], 30)
            self.assertEqual(payload["multi_source"]["status"], "fatal")
            self.assertEqual(payload["multi_source"]["metrics"]["quorum_failures"], 0)
            self.assertEqual(payload["alert_delivery"]["dead_letters"], 0)
            self.assertEqual(payload["alert_delivery"]["dispatches"], len(payload["alerts"]))
            self.assertTrue(payload["benchmark"]["summary"]["profile_memory"])
            self.assertIsNotNone(payload["benchmark"]["engines"][0]["peak_memory_mb"])
            reg = (out / "schema_registry.html").read_text(encoding="utf-8")
            self.assertIn("ownerFilter", reg)
            self.assertIn("data-owner=\"data-platform\"", reg)
            self.assertIn("diff-add", reg)
            manifest = json.loads((out / "run_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["status"], "ok")
            names = [a["name"] for a in manifest["artifacts"]]
            self.assertIn("lake_catalog", names)
            self.assertIn("alert_state", names)


if __name__ == "__main__":
    unittest.main()
