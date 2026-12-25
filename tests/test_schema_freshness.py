import tempfile
import unittest
from pathlib import Path

import pandas as pd

from aqdata_quality.repair import RetryQueue
from aqdata_quality.provenance import ProvenanceRegistry
from aqdata_quality.freshness import FreshnessChecker, FreshnessSpec
from aqdata_quality.contracts import diff_schema, normalize_frame


class SchemaTests(unittest.TestCase):
    def test_schema_diff_kinds(self):
        self.assertEqual(diff_schema(["a", "b"], ["a", "b"]).kind, "canonical")
        self.assertEqual(diff_schema(["b", "a"], ["a", "b"]).kind, "reorder_only")
        self.assertEqual(diff_schema(["a"], ["a", "b"]).kind, "missing_columns")
        self.assertEqual(diff_schema(["a", "b", "c"], ["a", "b"]).kind, "extra_columns")
        self.assertEqual(diff_schema(["a", "c"], ["a", "b"]).kind, "mixed")

    def test_normalize_frame(self):
        df = pd.DataFrame({"extra": [1], "b": [2]})
        out = normalize_frame(df, ["a", "b"])
        self.assertEqual(list(out.columns), ["a", "b", "extra"])
        self.assertTrue(pd.isna(out.loc[0, "a"]))
        self.assertEqual(out.loc[0, "b"], 2)


class FreshnessTests(unittest.TestCase):
    def test_ok_stale_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fresh = root / "fresh.parquet"
            stale = root / "stale.parquet"
            pd.DataFrame({"Date": pd.to_datetime(["2026-12-23", "2026-12-24"])}).to_parquet(fresh, index=False)
            pd.DataFrame({"Date": pd.to_datetime(["2026-12-10", "2026-12-11"])}).to_parquet(stale, index=False)
            report = FreshnessChecker().check(
                [
                    FreshnessSpec("fresh", fresh, "Date", 3),
                    FreshnessSpec("stale", stale, "Date", 3),
                    FreshnessSpec("missing", root / "none.parquet", "Date", 3),
                ],
                expected_date="2026-12-24",
            )
            by_name = {i.name: i for i in report.items}
            self.assertEqual(by_name["fresh"].status, "ok")
            self.assertEqual(by_name["stale"].status, "stale")
            self.assertGreater(by_name["stale"].lag_td, 3)
            self.assertEqual(by_name["missing"].status, "missing")
            self.assertEqual(report.status, "warn")

    def test_custom_trading_days(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "x.parquet"
            pd.DataFrame({"Date": pd.to_datetime(["2026-12-22"])}).to_parquet(p, index=False)
            report = FreshnessChecker(
                trading_days=["2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25"]
            ).check([FreshnessSpec("x", p, "Date", 3)], expected_date="2026-12-25")
            self.assertEqual(report.items[0].lag_td, 3)
            self.assertEqual(report.items[0].status, "ok")


class AuxiliaryTests(unittest.TestCase):
    def test_retry_queue(self):
        with tempfile.TemporaryDirectory() as tmp:
            q = RetryQueue(Path(tmp) / "queue.json")
            self.assertEqual(q.enqueue("daily", "000001", "timeout"), 1)
            self.assertEqual(q.enqueue("daily", "000001", "again"), 1)
            pending = q.pending("daily")
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["attempts"], 2)
            q.mark_done(["000001"], "daily")
            self.assertEqual(q.pending("daily"), [])

    def test_provenance_registry(self):
        with tempfile.TemporaryDirectory() as tmp:
            reg = ProvenanceRegistry(Path(tmp) / "prov.jsonl")
            reg.record("daily", "000001", "2026-12-24", "test", row_count=10)
            reg.record("daily", "000001", "2026-12-24", "test2", row_count=11)
            summary = reg.summary()
            self.assertEqual(summary["records"], 2)
            self.assertEqual(summary["latest"]["daily"], "2026-12-24")
            self.assertEqual(len(reg.deduplicated()), 1)
            self.assertEqual(reg.deduplicated()[0]["source"], "test2")


if __name__ == "__main__":
    unittest.main()
