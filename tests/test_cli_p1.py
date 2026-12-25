import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class CliP1Tests(unittest.TestCase):
    def _run(self, *args):
        root = Path(__file__).resolve().parents[1]
        env = os.environ.copy()
        env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
        return subprocess.run(
            [sys.executable, "-m", "aqdata_quality", *args],
            cwd=str(root),
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def test_validate_rules_engine_and_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "demo"
            self._run("demo", "--out-dir", str(out))
            manifest = Path(tmp) / "manifest.json"
            proc = self._run(
                "validate",
                "--input", str(out / "demo_data" / "daily" / "000001.parquet"),
                "--dataset", "stock_daily",
                "--engine", "pandas",
                "--manifest", str(manifest),
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("extreme_return", proc.stdout)
            payload = json.loads(manifest.read_text(encoding="utf-8"))
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(payload["stages"][0]["name"], "validate")

            proc2 = self._run(
                "validate",
                "--input", str(out / "demo_data" / "daily" / "000001.parquet"),
                "--dataset", "stock_daily",
                "--rules", str(Path(__file__).resolve().parents[1] / "examples" / "rules.json"),
                "--engine", "pandas",
            )
            self.assertEqual(proc2.returncode, 0, proc2.stderr)
            self.assertNotIn("extreme_return(warning", proc2.stdout)

    def test_clean_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "demo"
            self._run("demo", "--out-dir", str(out))
            manifest = Path(tmp) / "clean_manifest.json"
            target = Path(tmp) / "clean.parquet"
            report = Path(tmp) / "clean.json"
            proc = self._run(
                "clean",
                "--input", str(out / "demo_data" / "panel_raw.parquet"),
                "--output", str(target),
                "--report", str(report),
                "--manifest", str(manifest),
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertTrue(target.exists())
            payload = json.loads(manifest.read_text(encoding="utf-8"))
            self.assertEqual(payload["stages"][0]["name"], "clean")
            self.assertTrue(any(a["name"] == "cleaned_panel" for a in payload["artifacts"]))


if __name__ == "__main__":
    unittest.main()
