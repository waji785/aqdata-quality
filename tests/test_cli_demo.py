import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class CliDemoTests(unittest.TestCase):
    def _run(self, *args, cwd=None):
        env = os.environ.copy()
        root = Path(__file__).resolve().parents[1]
        env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
        return subprocess.run(
            [sys.executable, "-m", "aqdata_quality", *args],
            cwd=str(cwd or root),
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def test_demo_generates_report_and_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "demo"
            proc = self._run("demo", "--out-dir", str(out))
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue((out / "demo_report.html").exists())
            payload = json.loads((out / "demo_report.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["expected_date"], "2026-12-24")
            self.assertTrue(payload["validation"])
            self.assertEqual(payload["cleaning"]["na_after_pct"] < payload["cleaning"]["na_before_pct"], True)
            self.assertEqual(payload["freshness"]["status"], "warn")
            self.assertTrue((out / "demo_data" / "panel_cleaned.parquet").exists())

    def test_validate_returns_nonzero_for_fatal_daily(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "demo"
            self._run("demo", "--out-dir", str(out))
            proc = self._run("validate", "--input", str(out / "demo_data" / "daily"),
                             "--dataset", "stock_daily")
            self.assertEqual(proc.returncode, 1)
            self.assertIn("duplicate_date", proc.stdout)

    def test_clean_cli_with_policy(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "demo"
            self._run("demo", "--out-dir", str(out))
            target = Path(tmp) / "clean.parquet"
            report = Path(tmp) / "clean.json"
            proc = self._run(
                "clean",
                "--input", str(out / "demo_data" / "panel_raw.parquet"),
                "--output", str(target),
                "--report", str(report),
                "--policy", str(Path(__file__).resolve().parents[1] / "examples" / "config.json"),
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(target.exists())
            data = json.loads(report.read_text(encoding="utf-8"))
            self.assertIn("nonfinite_fixed", data)


if __name__ == "__main__":
    unittest.main()
