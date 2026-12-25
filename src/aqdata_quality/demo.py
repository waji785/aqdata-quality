"""Deterministic synthetic demo for quality gates and PIT cleaning."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .adapters import LocalParquetAdapter
from .alerts import (
    AlertRule,
    DurableAlertDispatcher,
    LogChannel,
    evaluate_record,
)
from .benchmark import run_benchmark
from .catalog.inventory import build_inventory, write_inventory
from .cleaning import CleaningPolicy, clean_panel
from .contracts.contract import ContractRegistry, DatasetContract
from .contracts.migration import ContractMigrator
from .contracts.rules import RuleConfig
from .contracts.spec import MIN30_BARS
from .freshness import FreshnessChecker, FreshnessSpec
from .joins import bitemporal_asof_join
from .lineage import LineageGraph
from .provenance import ProvenanceRegistry
from .repair import DeduplicateDateExecutor, RepairRunner, RetryQueue
from .reporting import write_dashboard, write_html_report, write_schema_ui
from .reporting.history import HistoryStore, sparkline_svg
from .run import RunManifestBuilder
from .storage import LakeCatalog, LocalStorage, PartitionedParquetStore
from .validators.cross_source import reconcile_frames, reconcile_multi
from .validators.statistical import detect_outliers
from .validators import check_daily_frame, check_minute_frame, check_tick_frame

EXPECTED_DATE = "2026-12-24"
CODES = ["000001", "000002", "000003", "000004"]
BAR_TIMES_30M = ["1000", "1030", "1100", "1130", "1330", "1400", "1430", "1500"]


def _atomic_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(path)


def _make_daily(rng: np.random.Generator, dates: pd.DatetimeIndex, code: str) -> pd.DataFrame:
    base = {"000001": 12.0, "000002": 22.0, "000003": 30.0, "000004": 16.0}[code]
    n = len(dates)
    rets = rng.normal(0, 0.012, n)
    close = base * np.cumprod(1 + rets)
    pre_close = np.r_[base, close[:-1]]
    open_ = pre_close * (1 + rng.normal(0, 0.004, n))
    high = np.maximum(open_, close) * (1 + rng.uniform(0.002, 0.012, n))
    low = np.minimum(open_, close) * (1 - rng.uniform(0.002, 0.012, n))
    volume = rng.integers(80_000, 600_000, n).astype(float)
    amount = close * volume * 100.0
    df = pd.DataFrame({
        "Date": dates,
        "stock_code": code,
        "Open": open_.round(3),
        "High": high.round(3),
        "Low": low.round(3),
        "Close": close.round(3),
        "PreClose": pre_close.round(3),
        "Volume": volume,
        "Amount": amount.round(2),
        "PeTTM": (close * rng.uniform(8, 20, n)).round(3),
        "ROE": rng.normal(0.10, 0.02, n).round(4),
        "net_buy": rng.choice([0.0, 0.0, 0.0, 1_000_000.0], n),
        "margin_balance": rng.uniform(1e8, 5e8, n).round(2),
        "mkt_ret": rng.normal(0, 0.01, n).round(5),
    })
    if code == "000001":
        # OHLC-consistent but extreme move: warning, not fatal.
        i = 10
        prev = df.loc[i - 1, "Close"]
        df.loc[i, "PreClose"] = prev
        df.loc[i, "Open"] = prev * 1.8
        df.loc[i, "Close"] = prev * 1.8
        df.loc[i, "High"] = prev * 1.82
        df.loc[i, "Low"] = prev * 1.78
    elif code == "000002":
        # Duplicate final date: fatal.
        df = pd.concat([df, df.tail(1)], ignore_index=True)
    elif code == "000003":
        # OHLC inconsistency and negative volume: two fatals.
        df.loc[5, "High"] = float(df.loc[5, "Low"]) * 0.9
        df.loc[6, "Volume"] = -1.0
    elif code == "000004":
        # Schema variant: a required column is absent.
        df = df.drop(columns=["PreClose"])
    return df


def _make_minute30(dates: pd.DatetimeIndex) -> dict[str, pd.DataFrame]:
    out: dict[str, pd.DataFrame] = {}
    for idx, code in enumerate(["000001", "000002"]):
        rows = []
        days = list(dates[-3:])
        if code == "000002":
            # Partial day + one missing day: warnings.
            days = days[:2]
        for di, day in enumerate(days):
            times = BAR_TIMES_30M
            if code == "000002" and di == 1:
                times = BAR_TIMES_30M[:6]
            for ti, tm in enumerate(times):
                price = 10.0 + idx + di * 0.1 + ti * 0.02
                rows.append({
                    "Date": day,
                    "Time": tm,
                    "open": round(price, 3),
                    "high": round(price * 1.01, 3),
                    "low": round(price * 0.99, 3),
                    "close": round(price * 1.005, 3),
                    "vol": 1000.0 + ti * 100,
                })
        out[code] = pd.DataFrame(rows)
    return out


def _make_tick(dates: pd.DatetimeIndex) -> pd.DataFrame:
    rows = []
    for day in dates[-2:]:
        for code in CODES:
            for i in range(50):
                price = 10.0 + i * 0.01
                rows.append({
                    "code": code,
                    "date": day.strftime("%Y-%m-%d"),
                    "time": f"09:{31 + i // 50:02d}:{i % 60:02d}"
                    if i < 50 else "10:00:00",
                    "price": round(price, 3),
                    "vol": 100 + i,
                    "buyorsell": 0 if i % 2 else 1,
                })
    return pd.DataFrame(rows)


def _make_clean_panel(rng: np.random.Generator, dates: pd.DatetimeIndex) -> pd.DataFrame:
    rows = []
    for day in dates[-10:]:
        market_ret = float(rng.normal(0, 0.01))
        for i, code in enumerate(CODES[:3]):
            rows.append({
                "stock_code": code,
                "Date": day,
                "close": round(10 + i + rng.normal(0, 0.2), 3),
                "volume": float(rng.integers(10_000, 100_000)),
                "net_buy": 0.0,
                "margin_balance": 1e8 + i * 1e7,
                "pe_ttm": float(10 + i * 2 + rng.normal(0, 1)),
                "alpha044": float(rng.normal(0, 0.2)),
                "is_limit_up": 0.0,
                "mkt_ret": round(market_ret, 5),
            })
    df = pd.DataFrame(rows)
    # Dense values with missing and non-finite values.
    first_date = df["Date"] == dates[-10]
    last_date = df["Date"] == dates[-1]
    df.loc[first_date & (df["stock_code"] == "000001"), "pe_ttm"] = np.nan
    df.loc[last_date & (df["stock_code"] == "000002"), "pe_ttm"] = np.nan
    df.loc[first_date & (df["stock_code"] == "000003"), "alpha044"] = np.inf
    df.loc[last_date & (df["stock_code"] == "000001"), "alpha044"] = -np.inf
    # Event, snapshot, price, flag, market-level fields.
    df.loc[first_date & (df["stock_code"] == "000001"), "net_buy"] = np.nan
    df.loc[first_date & (df["stock_code"] == "000002"), "margin_balance"] = np.nan
    df.loc[last_date & (df["stock_code"] == "000003"), "margin_balance"] = np.nan
    df.loc[last_date & (df["stock_code"] == "000001"), "close"] = np.nan
    df.loc[last_date & (df["stock_code"] == "000002"), "is_limit_up"] = np.nan
    df.loc[last_date & (df["stock_code"] == "000001"), "mkt_ret"] = np.nan
    return df


def run_demo(out_dir: str | Path = "demo_output") -> dict[str, Any]:
    """Generate synthetic dirty data, run all P0 components and write a report."""
    out = Path(out_dir)
    data_dir = out / "demo_data"
    data_dir.mkdir(parents=True, exist_ok=True)
    builder = RunManifestBuilder("demo")
    rng = np.random.default_rng(20261224)
    dates = pd.bdate_range(end=EXPECTED_DATE, periods=20)
    expected_dates = [d.strftime("%Y-%m-%d") for d in dates[-3:]]

    # 1. Daily datasets.
    daily_dir = data_dir / "daily"
    daily_frames = {}
    daily_reports = []
    for code in CODES:
        frame = _make_daily(rng, dates, code)
        daily_frames[code] = frame
        _atomic_parquet(frame, daily_dir / f"{code}.parquet")

    # P1 local adapter: read the saved files back through a generic parquet layer.
    adapter = LocalParquetAdapter(data_dir)
    daily_frames = adapter.read_daily_dir(CODES)
    daily_reports = [check_daily_frame(daily_frames[c], code=c) for c in CODES]
    configured_daily = check_daily_frame(
        daily_frames["000001"],
        code="000001",
        rules=RuleConfig.from_dict({"rules": {"extreme_return": {"severity": "info"}}}),
    )
    contract = DatasetContract.from_frame(
        daily_frames["000001"],
        dataset="stock_daily_demo",
        version="1.0.0",
        keys=("Date",),
        date_col="Date",
        required_cols=("Date", "Open", "High", "Low", "Close", "PreClose", "Volume"),
        description="Synthetic demo daily contract",
        owner="data-platform",
        column_owners={
            "Date": "data-platform",
            "Close": "market-data",
            "Volume": "market-data",
        },
    )
    contract_report = contract.validate_frame(daily_frames["000001"], allow_extra=True)
    registry = ContractRegistry(out / "contracts.json")
    registry.register(contract)
    contract_path = out / "contract_stock_daily_demo.json"
    with open(contract_path, "w", encoding="utf-8") as f:
        json.dump(contract.to_dict(), f, ensure_ascii=False, indent=1)
    builder.record_stage("contract", summary={
        "dataset": contract.dataset,
        "version": contract.version,
        "status": contract_report.status,
        "columns": len(contract.columns),
    })
    contract_v2 = DatasetContract.from_frame(
        daily_frames["000001"].assign(adj_factor=1.0),
        dataset="stock_daily_demo",
        version="1.0.1",
        keys=("Date",),
        date_col="Date",
        required_cols=("Date", "Open", "High", "Low", "Close", "PreClose", "Volume"),
        description="Adds adj_factor with a migration default",
        owner="data-platform",
        column_owners={
            "Date": "data-platform",
            "Close": "market-data",
            "Volume": "market-data",
            "adj_factor": "market-data",
        },
    )
    registry.register(contract_v2)
    migrated_daily, migration_report = ContractMigrator(contract, contract_v2).migrate(
        daily_frames["000001"], defaults={"adj_factor": 1.0},
    )
    migration_path = out / "migration_report.json"
    with open(migration_path, "w", encoding="utf-8") as f:
        json.dump(migration_report.to_dict(), f, ensure_ascii=False, indent=1)
    schema_ui_path = write_schema_ui(
        out / "contracts.json", out / "schema_registry.html",
    )
    builder.record_stage("contract_migration", summary={
        "from": contract.version,
        "to": contract_v2.version,
        "status": migration_report.status,
        "added": migration_report.added_columns,
    })

    # 2. 30-minute datasets.
    min_dir = data_dir / "minute30"
    minute_reports = []
    for code, frame in _make_minute30(dates).items():
        _atomic_parquet(frame, min_dir / f"{code}.parquet")
        minute_reports.append(
            check_minute_frame(
                frame,
                code=code,
                spec=MIN30_BARS,
                expected_dates=expected_dates,
                traded_dates=expected_dates,
            )
        )

    # 3. Tick dataset (missing the last expected date -> fatal).
    tick = _make_tick(dates)
    tick_report = check_tick_frame(
        tick, expected_dates=expected_dates, universe_size=len(CODES)
    )
    builder.record_stage("validate", summary={
        "reports": len(daily_reports) + len(minute_reports) + 1,
        "fatal": sum(1 for r in daily_reports + minute_reports + [tick_report] if r.fatal),
        "warnings": sum(1 for r in daily_reports + minute_reports + [tick_report] if r.warnings),
    })

    # 4. PIT semantic cleaning.
    panel = _make_clean_panel(rng, dates)
    _atomic_parquet(panel, data_dir / "panel_raw.parquet")
    clean_result = clean_panel(
        panel,
        policy=CleaningPolicy(add_na_flags=True, min_cross=2),
        date_col="Date",
        code_col="stock_code",
    )
    _atomic_parquet(clean_result.df, data_dir / "panel_cleaned.parquet")
    builder.record_stage("clean", summary={
        "rows": clean_result.report.rows,
        "columns_changed": clean_result.report.columns_changed,
        "nonfinite_fixed": clean_result.report.nonfinite_fixed,
        "na_after_pct": round(clean_result.report.na_after_pct, 4),
    })

    # 4b. Partitioned lake with immutable files + catalog snapshots/time travel.
    lake_store = PartitionedParquetStore(
        LocalStorage(out / "lake"), layout="date", date_col="Date",
        immutable_versions=True,
    )
    lake_parts = lake_store.write(clean_result.df, "panel_cleaned")
    lake_catalog = LakeCatalog(lake_store.backend)
    snap1 = lake_catalog.commit("panel_cleaned", lake_store, operation="initial_write")
    lake_store.write(clean_result.df, "panel_cleaned")
    snap2 = lake_catalog.commit("panel_cleaned", lake_store, operation="overwrite")
    lake_stats = lake_store.stats("panel_cleaned")
    lake_read = lake_store.read(
        "panel_cleaned",
        start=dates[0].strftime("%Y-%m-%d"),
        end=dates[-1].strftime("%Y-%m-%d"),
        columns=["Date", "stock_code", "pe_ttm"],
    )
    time_travel_v1 = lake_catalog.read_snapshot(
        "panel_cleaned", lake_store, 1,
        columns=["Date", "stock_code", "pe_ttm"],
    )
    rollback_snap = lake_catalog.rollback("panel_cleaned", 1)
    current_rows = len(lake_catalog.read_snapshot("panel_cleaned", lake_store))
    lake_manifest_path = out / "lake" / "panel_cleaned" / "_manifest.json"
    lake_catalog_path = out / "lake" / "_catalog.json"
    builder.record_stage("lake", summary={
        "partitions": lake_stats["partitions"],
        "rows": lake_stats["rows"],
        "read_rows": int(len(lake_read)),
        "snapshots": len(lake_catalog.history("panel_cleaned")),
        "time_travel_rows": int(len(time_travel_v1)),
    })

    # 4c. Statistical outlier detection (PIT rolling MAD) and cross-source reconciliation.
    outlier_input = clean_result.df.copy()
    if len(outlier_input):
        outlier_input.loc[outlier_input.index[-1], "pe_ttm"] = 9999.0
    outlier_result = detect_outliers(
        outlier_input, "pe_ttm", method="mad", threshold=4.0,
        window=10, min_obs=5, date_col="Date", group_col="stock_code",
    )
    reference = clean_result.df[["Date", "stock_code", "close"]].copy()
    if len(reference):
        reference.loc[reference.index[0], "close"] = float(reference.loc[reference.index[0], "close"]) * 1.05
    reconciliation = reconcile_frames(
        clean_result.df[["Date", "stock_code", "close"]],
        reference,
        keys=["Date", "stock_code"],
        value_columns=["close"],
        rel_tol=0.01,
        left_name="primary_daily",
        right_name="reference_daily",
    )
    primary_close = clean_result.df[["Date", "stock_code", "close"]].copy()
    vendor_b = primary_close.copy()
    multi_source = reconcile_multi(
        primary_close,
        {"vendor_a": reference, "vendor_b": vendor_b},
        keys=["Date", "stock_code"],
        value_columns=["close"],
        rel_tol=0.01,
        min_agreement=2,
    )
    builder.record_stage("statistics", summary={
        "outlier_flags": outlier_result.flagged,
        "reconciliation_status": reconciliation.status,
        "mismatches": reconciliation.metrics.get("total_mismatches", 0),
        "multi_source_status": multi_source.status,
        "quorum_failures": multi_source.metrics.get("quorum_failures", 0),
    })

    # 5. Freshness.
    fresh = pd.DataFrame({
        "Date": dates[-2:],
        "value": [1.0, 2.0],
    })
    stale = pd.DataFrame({
        "Date": dates[-10:-7],
        "value": [1.0, 2.0, 3.0],
    })
    _atomic_parquet(fresh, data_dir / "daily_basic.parquet")
    _atomic_parquet(stale, data_dir / "industry_flow.parquet")
    freshness = FreshnessChecker().check(
        [
            FreshnessSpec("daily_basic", data_dir / "daily_basic.parquet", "Date", 3),
            FreshnessSpec("industry_flow", data_dir / "industry_flow.parquet", "Date", 3),
        ],
        expected_date=EXPECTED_DATE,
    )
    builder.record_stage("freshness", status=freshness.status, summary={
        "items": len(freshness.items),
        "stale": len(freshness.stale),
    })

    # 5b. Bitemporal as-of join: revisions only become visible at known_at.
    financial_revisions = pd.DataFrame([
        {"stock_code": "000001", "effective_date": "2025-12-30",
         "known_at": "2026-03-31", "eps": 1.00},
        {"stock_code": "000001", "effective_date": "2025-12-30",
         "known_at": "2026-04-30", "eps": 1.10},
        {"stock_code": "000001", "effective_date": "2025-12-30",
         "known_at": "2026-06-30", "eps": 1.15},
    ])
    observations = pd.DataFrame({
        "stock_code": ["000001"] * 5,
        "Date": ["2026-02-01", "2026-03-15", "2026-04-15", "2026-05-15", "2026-07-01"],
    })
    bitemporal = bitemporal_asof_join(
        observations,
        financial_revisions,
        left_time="Date",
        effective_col="effective_date",
        known_col="known_at",
        by="stock_code",
    )
    _atomic_parquet(financial_revisions, data_dir / "financial_revisions.parquet")
    _atomic_parquet(observations, data_dir / "bitemporal_observations.parquet")
    _atomic_parquet(bitemporal, data_dir / "bitemporal_joined.parquet")
    builder.record_stage("bitemporal_join", summary={
        "observations": len(observations),
        "matched": int(bitemporal["eps"].notna().sum()),
    })

    # 5c. Pluggable repair executor + audit trail.
    repair_target = data_dir / "repair_demo" / "000002.parquet"
    _atomic_parquet(daily_frames["000002"], repair_target)
    repair_queue = RetryQueue(out / "repair_queue.json")
    repair_queue.enqueue(
        "stock_daily",
        "000002",
        "duplicate_date",
        action="deduplicate_date",
        payload={"path": str(repair_target)},
    )
    repair_runner = RepairRunner(
        repair_queue,
        handlers={"deduplicate_date": DeduplicateDateExecutor()},
        audit_path=out / "repair_audit.jsonl",
        run_id=builder.manifest.run_id,
    )
    repair_records = repair_runner.execute_pending()
    repair_audit = repair_runner.load_audit()
    repair_check = check_daily_frame(pd.read_parquet(repair_target), code="000002")
    builder.record_stage("repair", summary={
        "tasks": len(repair_records),
        "fixed": sum(1 for r in repair_records if r.get("status") == "ok"),
        "after_status": repair_check.status,
    })

    # 5d. Column-level lineage graph.
    lineage = LineageGraph()
    lineage.add_node("source:daily_panel", "panel_raw.parquet", "dataset",
                     path=str(data_dir / "panel_raw.parquet"))
    lineage.add_node("source:financial_revisions", "financial_revisions.parquet", "dataset",
                     path=str(data_dir / "financial_revisions.parquet"))
    lineage.add_node("source:observations", "bitemporal_observations.parquet", "dataset",
                     path=str(data_dir / "bitemporal_observations.parquet"))
    lineage.add_node("cleaned:panel", "panel_cleaned.parquet", "dataset",
                     path=str(data_dir / "panel_cleaned.parquet"))
    lineage.add_node("join:bitemporal", "bitemporal_joined.parquet", "dataset",
                     path=str(data_dir / "bitemporal_joined.parquet"))
    lineage.add_node("report:demo", "demo_report.html", "report")
    for col in ("close", "volume", "net_buy", "margin_balance",
                "pe_ttm", "alpha044", "is_limit_up", "mkt_ret"):
        lineage.add_edge(
            "source:daily_panel", "cleaned:panel", "clean_panel",
            run_id=builder.manifest.run_id, column_map={col: [col]},
        )
    lineage.add_edge(
        "source:daily_panel", "cleaned:panel", "clean_panel",
        run_id=builder.manifest.run_id,
        column_map={"_na_pe_ttm": ["pe_ttm"], "_na_alpha044": ["alpha044"]},
    )
    lineage.add_edge(
        "source:financial_revisions", "join:bitemporal", "bitemporal_asof_join",
        run_id=builder.manifest.run_id,
        column_map={"eps": ["eps"], "known_at": ["known_at"],
                    "effective_date": ["effective_date"]},
    )
    lineage.add_edge(
        "source:observations", "join:bitemporal", "bitemporal_asof_join",
        run_id=builder.manifest.run_id,
        column_map={"Date": ["Date"], "stock_code": ["stock_code"]},
    )
    lineage.add_edge(
        "cleaned:panel", "report:demo", "render_report",
        run_id=builder.manifest.run_id, columns=["pe_ttm", "alpha044"],
    )
    lineage.add_edge(
        "join:bitemporal", "report:demo", "render_report",
        run_id=builder.manifest.run_id, columns=["eps"],
    )
    lineage_path = lineage.to_json(out / "lineage.json")
    lineage_mmd = out / "lineage.mmd"
    lineage_mmd.write_text(lineage.to_mermaid(), encoding="utf-8")
    builder.record_stage("lineage", summary=lineage.summary())

    # 6. Inventory.
    inventory = build_inventory([data_dir])
    inventory_paths = write_inventory(inventory, out)
    builder.record_stage("inventory", summary={"records": len(inventory)})

    # 7. Provenance sidecar.
    prov = ProvenanceRegistry(out / "provenance.jsonl")
    for code in CODES:
        prov.record(
            dataset="daily",
            key=code,
            date=EXPECTED_DATE,
            source="synthetic_demo",
            evidence="generated by aqdata_quality.demo",
            row_count=len(daily_frames[code]),
        )
    prov.record(
        dataset="cleaning",
        key="panel",
        date=EXPECTED_DATE,
        source="synthetic_demo",
        evidence="PIT cleaning demo",
        row_count=len(clean_result.df),
    )
    provenance_summary = prov.summary()
    builder.record_stage("provenance", summary={"records": provenance_summary["records"]})

    all_reports = daily_reports + minute_reports + [tick_report]
    overall_status = "fatal" if any(r.fatal for r in all_reports) else (
        "warn" if any(r.warnings for r in all_reports) else "ok"
    )

    def _date_or_none(v):
        return None if pd.isna(v) else str(v)[:10]

    bitemporal_records = []
    for _, row in bitemporal.iterrows():
        bitemporal_records.append({
            "stock_code": row.get("stock_code"),
            "Date": _date_or_none(row.get("Date")),
            "effective_date": _date_or_none(row.get("effective_date")),
            "known_at": _date_or_none(row.get("known_at")),
            "eps": None if pd.isna(row.get("eps")) else float(row.get("eps")),
        })

    # 7b. Run history and trend sparkline.
    history_store = HistoryStore(out / "history.jsonl")
    seeded_history = False
    if not history_store.load():
        seeded_history = True
        for idx, (na_before, na_after, fatal, warnings) in enumerate([
            (4.8, 1.2, 2, 2), (4.2, 1.0, 2, 3),
            (3.9, 0.9, 1, 3), (3.6, 0.7, 2, 2),
        ]):
            history_store.append({
                "run_id": f"seed-{idx + 1:02d}",
                "timestamp": f"2026-12-{20 + idx:02d} 09:00:00",
                "status": "warn",
                "fatal": fatal,
                "warnings": warnings,
                "cleaning_na_before_pct": na_before,
                "cleaning_na_after_pct": na_after,
                "freshness_stale": 1,
                "synthetic_seed": True,
            })
    history_store.append({
        "run_id": builder.manifest.run_id,
        "status": overall_status,
        "datasets": len(all_reports),
        "fatal": sum(1 for r in all_reports if r.fatal),
        "warnings": sum(1 for r in all_reports if r.warnings),
        "cleaning_na_before_pct": round(clean_result.report.na_before_pct, 4),
        "cleaning_na_after_pct": round(clean_result.report.na_after_pct, 4),
        "freshness_stale": len(freshness.stale),
        "synthetic_seed": False,
    })
    history_records = history_store.load(limit=10)
    history_svg = sparkline_svg(
        [r.get("cleaning_na_after_pct") for r in history_records],
        labels=[r.get("run_id", "") for r in history_records],
        title="Cleaning NA% after (lower is better)",
    )
    builder.record_stage("history", summary={
        "records": len(history_records),
        "seeded": seeded_history,
    })
    dashboard_path = write_dashboard(
        out / "history.jsonl",
        out / "dashboard.html",
        subtitle="Synthetic demo history for quality and cleaning trends",
    )
    builder.record_stage("dashboard", summary={"path": str(dashboard_path)})
    alert_rules = [
        AlertRule("fatal_issues", "fatal", ">=", 1, "critical",
                  "Fatal data quality issues detected"),
        AlertRule("warnings_high", "warnings", ">=", 2, "warning",
                  "Multiple data quality warnings"),
        AlertRule("freshness_stale", "freshness_stale", ">=", 1, "warning",
                  "Freshness has stale datasets"),
    ]
    latest_record = history_records[-1] if history_records else {}
    alert_events = evaluate_record(latest_record, alert_rules)
    alert_log_path = out / "alert_events.jsonl"
    alert_state_path = out / "alert_state.json"
    if alert_log_path.exists():
        alert_log_path.unlink()
    if alert_state_path.exists():
        alert_state_path.unlink()
    durable_alerts = DurableAlertDispatcher(
        [LogChannel(alert_log_path)], alert_state_path,
        max_attempts=2, base_delay=0.0,
    )
    alert_dispatches = durable_alerts.dispatch(alert_events)
    builder.record_stage("alerts", summary={
        "events": len(alert_events),
        "dispatches": len(alert_dispatches),
        "pending": len(durable_alerts.pending()),
        "dead_letters": len(durable_alerts.dead_letters()),
    })
    bench = run_benchmark(
        files=2, rows_per_file=80, out_json=out / "benchmark.json",
    )
    builder.record_stage("benchmark", summary={
        "engines": [e["engine"] for e in bench["engines"]],
    })
    builder.finish("ok")
    payload = {
        "generated_at": pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
        "expected_date": EXPECTED_DATE,
        "validation": [r.to_dict() for r in all_reports],
        "cleaning": clean_result.report.to_dict(),
        "freshness": freshness.to_dict(),
        "inventory": [r.to_dict() for r in inventory],
        "provenance": provenance_summary,
        "bitemporal": bitemporal_records,
        "history": history_records,
        "rule_config_demo": {
            "default_status": daily_reports[0].status,
            "configured_status": configured_daily.status,
        },
        "contract": {
            "dataset": contract.dataset,
            "version": contract.version,
            "owner": contract.owner,
            "schema_id": contract.schema_id,
            "contract_hash": contract.contract_hash(),
            "report": contract_report.to_dict(),
        },
        "lineage": {
            "summary": lineage.summary(),
            "nodes": [n.to_dict() for n in lineage.nodes.values()],
            "edges": [e.to_dict() for e in lineage.edges],
        },
        "repair_audit": repair_audit,
        "dashboard": str(dashboard_path),
        "lake": {
            "stats": lake_stats,
            "partitions": [p.to_dict() for p in lake_parts],
            "read_rows": int(len(lake_read)),
            "catalog": lake_catalog.tables(),
            "snapshots": [s.to_dict() for s in lake_catalog.history("panel_cleaned")],
            "time_travel_v1_rows": int(len(time_travel_v1)),
            "rolled_back_version": rollback_snap.version,
            "current_rows_after_rollback": int(current_rows),
        },
        "outliers": outlier_result.summary(),
        "reconciliation": reconciliation.to_dict(),
        "multi_source": multi_source.to_dict(),
        "migration": migration_report.to_dict(),
        "alerts": [e.to_dict() for e in alert_events],
        "alert_delivery": {
            "state_path": str(alert_state_path),
            "dispatches": len(alert_dispatches),
            "pending": len(durable_alerts.pending()),
            "dead_letters": len(durable_alerts.dead_letters()),
        },
        "benchmark": bench,
        "schema_registry": str(schema_ui_path),
        "manifest": builder.manifest.to_dict(),
    }
    json_path = out / "demo_report.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1, default=str)

    # 8. HTML report.
    validation_rows = []
    for r in all_reports:
        issues = "; ".join(
            f"{i.check}({i.severity}:{i.count})" for i in r.issues
        ) or "-"
        validation_rows.append([r.dataset, r.partition, r.rows, r.status, issues])

    cleaning_rows = []
    for s in sorted(clean_result.report.per_column, key=lambda x: -x.na_before_pct):
        cleaning_rows.append([
            s.column, s.semantic, s.method,
            f"{s.na_before_pct:.2f}%", f"{s.na_after_pct:.2f}%",
            s.nonfinite_fixed, "yes" if s.na_flag_added else "-",
        ])

    freshness_rows = [
        [i.name, i.last_date, i.expected_date, i.lag_td, i.status]
        for i in freshness.items
    ]
    inventory_rows = [
        [r.name, r.rows, r.cols, r.date_min, r.date_max, r.schema_id, r.status]
        for r in inventory
    ]
    bitemporal_rows = [
        [r["stock_code"], r["Date"], "no match" if r["eps"] is None else r["eps"],
         r["known_at"] or "-"]
        for r in bitemporal_records
    ]
    rule_rows = [
        ["000001 default", "extreme_return", "warning", daily_reports[0].status],
        ["000001 configured", "extreme_return", "info", configured_daily.status],
    ]
    history_rows = [
        [r.get("run_id"), r.get("timestamp"), r.get("status"),
         r.get("fatal"), r.get("warnings"),
         r.get("cleaning_na_before_pct"), r.get("cleaning_na_after_pct")]
        for r in history_records
    ]
    manifest_rows = [
        [s.name, s.status, s.duration_s, json.dumps(s.summary, ensure_ascii=False)]
        for s in builder.manifest.stages
    ]
    contract_rows = [[
        contract.dataset, contract.version, contract.schema_id,
        contract.contract_hash(), contract_report.status,
        len(contract.columns), len(contract_report.issues),
    ]]
    lineage_rows = [
        [e.source, e.target, e.operation, ", ".join(sorted(e.column_map.keys())) or "*"]
        for e in lineage.edges
    ]
    repair_rows = [
        [r.get("dataset"), r.get("key"), r.get("action"), r.get("status"),
         r.get("result", {}).get("rows_before"),
         r.get("result", {}).get("rows_after"),
         r.get("result", {}).get("message")]
        for r in repair_records
    ]
    lake_rows = [
        [p.partition, p.rows, p.bytes, p.sha256, p.date_min]
        for p in lake_parts
    ]
    snapshot_rows = [
        [s.version, s.snapshot_id, s.parent or "-", s.operation, s.rows,
         s.partitions, s.created_at]
        for s in lake_catalog.history("panel_cleaned")
    ]
    outlier_rows = [[
        outlier_result.column, outlier_result.method,
        outlier_result.threshold, outlier_result.window,
        outlier_result.rows, outlier_result.flagged,
        round(outlier_result.rate, 4),
    ]]
    recon_rows = [
        [i.check, i.severity, i.count, i.detail] for i in reconciliation.issues
    ] or [["no_issue", "ok", 0, "sources reconcile within tolerance"]]
    multi_rows = [
        ["vendor_a", multi_source.vendor_reports["vendor_a"].status,
         multi_source.vendor_reports["vendor_a"].metrics.get("total_mismatches", 0)],
        ["vendor_b", multi_source.vendor_reports["vendor_b"].status,
         multi_source.vendor_reports["vendor_b"].metrics.get("total_mismatches", 0)],
        ["quorum", multi_source.status,
         multi_source.metrics.get("quorum_failures", 0)],
    ]
    migration_rows = [[
        f"{migration_report.from_version} -> {migration_report.to_version}",
        migration_report.status,
        ", ".join(migration_report.added_columns) or "-",
        ", ".join(migration_report.removed_columns) or "-",
        migration_report.rows_out,
    ]]
    alert_rows = [
        [e.rule, e.severity, e.field, e.value, e.message] for e in alert_events
    ]
    bench_rows = [
        [e["engine"], e["ok"], e["files"], e["rows"], e["seconds"],
         e["rows_per_second"], e.get("peak_memory_mb"), e.get("relative_to_pandas")]
        for e in bench["engines"]
    ]

    sections = [
        {
            "title": "Validation overview",
            "status": "fatal" if any(r.fatal for r in all_reports) else (
                "warn" if any(r.warnings for r in all_reports) else "ok"
            ),
            "summary": (
                "Synthetic daily/minute/tick data with injected defects. "
                "Fatal issues block publication; warnings are recorded."
            ),
            "columns": ["dataset", "partition", "rows", "status", "issues"],
            "rows": validation_rows,
            "metrics": {
                "datasets checked": len(all_reports),
                "fatal partitions": sum(1 for r in all_reports if r.fatal),
                "warning partitions": sum(1 for r in all_reports if r.warnings),
            },
        },
        {
            "title": "PIT semantic cleaning",
            "status": "ok",
            "summary": (
                "EVENT/FLAG -> 0, SNAPSHOT -> per-code ffill, MARKET -> date ffill, "
                "DENSE -> same-day cross-sectional median -> ffill -> 0, PRICEVOL -> untouched."
            ),
            "columns": ["column", "semantic", "method", "NA before", "NA after", "nonfinite fixed", "_na_ flag"],
            "rows": cleaning_rows,
            "metrics": {
                "rows": clean_result.report.rows,
                "columns changed": clean_result.report.columns_changed,
                "nonfinite fixed": clean_result.report.nonfinite_fixed,
                "NA before": f"{clean_result.report.na_before_pct:.2f}%",
                "NA after": f"{clean_result.report.na_after_pct:.2f}%",
            },
        },
        {
            "title": "Versioned dataset contract",
            "status": contract_report.status,
            "summary": (
                "DatasetContract captures column dtypes, keys, required columns, "
                "schema id and contract hash; contracts are versioned in a JSON registry."
            ),
            "columns": ["dataset", "version", "schema_id", "contract_hash",
                        "status", "columns", "issues"],
            "rows": contract_rows,
        },
        {
            "title": "Contract migration & schema registry UI",
            "status": migration_report.status,
            "summary": (
                "ContractMigrator plans and applies 1.0.0 -> 1.0.1; "
                "write_schema_ui renders a filterable standalone registry page."
            ),
            "columns": ["versions", "status", "added", "removed", "rows out"],
            "rows": migration_rows,
            "metrics": {
                "migrated rows": migration_report.rows_out,
                "registry page": str(schema_ui_path),
            },
        },
        {
            "title": "Partitioned data lake (local backend)",
            "status": "ok",
            "summary": (
                "Cleaned panel written as date=YYYY-MM-DD partitions with a "
                "_manifest.json; the same store works on S3Storage."
            ),
            "columns": ["partition", "rows", "bytes", "sha256", "date"],
            "rows": lake_rows,
            "metrics": {
                "partitions": lake_stats["partitions"],
                "rows": lake_stats["rows"],
                "read rows": int(len(lake_read)),
                "snapshots": len(snapshot_rows),
                "time-travel rows": int(len(time_travel_v1)),
            },
        },
        {
            "title": "Lake catalog snapshots & time travel",
            "status": "ok",
            "summary": (
                "Immutable parquet files + _catalog.json snapshots; rollback changes "
                "the catalog current version without deleting historical files."
            ),
            "columns": ["version", "snapshot", "parent", "operation", "rows",
                        "partitions", "created_at"],
            "rows": snapshot_rows,
            "metrics": {
                "rolled back version": rollback_snap.version,
                "rows at rollback": int(current_rows),
            },
        },
        {
            "title": "Statistical outliers & cross-source reconciliation",
            "status": reconciliation.status,
            "summary": (
                "PIT rolling MAD outlier detection and outer-join value reconciliation "
                "with tolerance-based mismatch reporting."
            ),
            "columns": ["column", "method", "threshold", "window", "rows", "flagged", "rate"],
            "rows": outlier_rows,
            "metrics": {
                "outliers flagged": outlier_result.flagged,
                "reconciliation mismatches": reconciliation.metrics.get("total_mismatches", 0),
            },
        },
        {
            "title": "Cross-source reconciliation detail",
            "status": reconciliation.status,
            "summary": "One row was intentionally perturbed by 5% in the synthetic reference source.",
            "columns": ["check", "severity", "count", "detail"],
            "rows": recon_rows,
        },
        {
            "title": "Multi-vendor quorum reconciliation",
            "status": multi_source.status,
            "summary": (
                "Primary + two vendors: consensus median, per-source deviations and "
                "min_agreement quorum check."
            ),
            "columns": ["source", "status", "mismatches / quorum failures"],
            "rows": multi_rows,
            "metrics": {
                "sources": multi_source.metrics.get("sources", 0),
                "quorum failures": multi_source.metrics.get("quorum_failures", 0),
            },
        },
        {
            "title": "Bitemporal as-of join (financial revisions)",
            "status": "ok",
            "summary": (
                "A revision is visible only when effective_date <= observation date "
                "and known_at <= observation date. Future announcements cannot leak backward."
            ),
            "columns": ["stock", "as of", "eps (as-of)", "matched known_at"],
            "rows": bitemporal_rows,
        },
        {
            "title": "Configurable rule severity",
            "status": "ok",
            "summary": (
                "The same extreme_return issue can be downgraded from warning to info "
                "through a JSON RuleConfig; fatal rules can also be disabled or overridden."
            ),
            "columns": ["case", "rule", "severity", "report status"],
            "rows": rule_rows,
        },
        {
            "title": "Column-level lineage",
            "status": "ok",
            "summary": "Nodes, edges and column mappings are persisted to lineage.json and lineage.mmd.",
            "columns": ["source", "target", "operation", "columns"],
            "rows": lineage_rows,
            "metrics": {
                "nodes": lineage.summary()["nodes"],
                "edges": lineage.summary()["edges"],
            },
            "notes": lineage.to_mermaid(),
        },
        {
            "title": "Repair queue & audit trail",
            "status": "ok",
            "summary": "DeduplicateDateExecutor repairs the duplicate-date demo file; audit is append-only JSONL.",
            "columns": ["dataset", "key", "action", "status", "rows before", "rows after", "message"],
            "rows": repair_rows,
        },
        {
            "title": "Freshness SLA",
            "status": freshness.status,
            "columns": ["dataset", "last date", "expected", "lag (trading days)", "status"],
            "rows": freshness_rows,
        },
        {
            "title": "Parquet inventory",
            "status": "ok",
            "columns": ["name", "rows", "cols", "date min", "date max", "schema", "status"],
            "rows": inventory_rows,
        },
        {
            "title": "Provenance sidecar",
            "status": "ok",
            "summary": "Append-only JSONL registry records source, evidence and row counts without rewriting data.",
            "notes": provenance_summary,
        },
        {
            "title": "Alert hooks",
            "status": "warn" if alert_events else "ok",
            "summary": "Alert rules evaluated against the latest history record and dispatched to a JSONL log channel.",
            "columns": ["rule", "severity", "field", "value", "message"],
            "rows": alert_rows,
            "metrics": {
                "events": len(alert_events),
                "dispatches": len(alert_dispatches),
            },
        },
        {
            "title": "Engine benchmark (synthetic + memory profile)",
            "status": "ok",
            "summary": (
                "Small smoke benchmark across available pandas / Polars / DuckDB scanners; "
                "peak_mb uses tracemalloc (Python allocations)."
            ),
            "columns": ["engine", "ok", "files", "rows", "seconds", "rows/s",
                        "peak MB", "relative to pandas"],
            "rows": bench_rows,
            "metrics": {
                "fastest": bench.get("summary", {}).get("fastest", "-"),
                "engines ok": bench.get("summary", {}).get("engines_ok", 0),
            },
        },
        {
            "title": "Run history trend",
            "status": "ok",
            "summary": (
                "Dependency-free inline SVG sparkline from the JSONL history store."
                + (" Seed points are synthetic for demo visualization." if seeded_history else "")
            ),
            "chart_svg": history_svg,
            "columns": ["run_id", "timestamp", "status", "fatal", "warnings", "NA before %", "NA after %"],
            "rows": history_rows,
        },
        {
            "title": "Run manifest",
            "status": builder.manifest.status,
            "summary": "Stages and reproducibility metadata collected during this run.",
            "columns": ["stage", "status", "duration_s", "summary"],
            "rows": manifest_rows,
        },
    ]
    html_path = write_html_report(
        out / "demo_report.html",
        "aqdata-quality demo report",
        sections,
        subtitle="Point-in-time quality gate and semantic cleaning for A-share market data",
    )

    # 8. Finalize artifacts and run manifest.
    for code in CODES:
        builder.add_artifact(
            f"daily_{code}",
            daily_dir / f"{code}.parquet",
            "parquet",
            rows=len(daily_frames[code]),
        )
    builder.add_artifact(
        "cleaned_panel", data_dir / "panel_cleaned.parquet", "parquet",
        rows=len(clean_result.df),
    )
    builder.add_artifact(
        "bitemporal_joined", data_dir / "bitemporal_joined.parquet", "parquet",
        rows=len(bitemporal),
    )
    builder.add_artifact("inventory_json", inventory_paths["json"], "json", rows=len(inventory))
    builder.add_artifact("contract_json", contract_path, "json")
    builder.add_artifact("migration_report_json", migration_path, "json")
    builder.add_artifact("schema_registry_html", schema_ui_path, "html")
    builder.add_artifact("lake_manifest", lake_manifest_path, "json", rows=len(lake_parts))
    builder.add_artifact("lake_catalog", lake_catalog_path, "json",
                         rows=len(lake_catalog.history("panel_cleaned")))
    builder.add_artifact("alert_events", alert_log_path, "jsonl", rows=len(alert_events))
    builder.add_artifact("alert_state", alert_state_path, "json", rows=len(alert_dispatches))
    builder.add_artifact("benchmark_json", out / "benchmark.json", "json",
                         rows=len(bench["engines"]))
    builder.add_artifact("lineage_json", lineage_path, "json")
    builder.add_artifact("lineage_mermaid", lineage_mmd, "text")
    builder.add_artifact("repair_audit", out / "repair_audit.jsonl", "jsonl", rows=len(repair_audit))
    builder.add_artifact("repaired_daily", repair_target, "parquet",
                         rows=len(pd.read_parquet(repair_target)))
    builder.add_artifact("dashboard_html", dashboard_path, "html")
    builder.add_artifact("report_json", json_path, "json")
    builder.add_artifact("report_html", html_path, "html")
    builder.record_stage("report", summary={
        "html": html_path, "json": str(json_path),
    })
    builder.finish("ok")
    manifest_path = builder.write(
        out / "run_manifest.json",
        history_path=out / "run_history.jsonl",
    )

    return {
        "out_dir": str(out),
        "html": html_path,
        "json": str(json_path),
        "manifest": manifest_path,
        "inventory": inventory_paths,
        "cleaned_panel": str(data_dir / "panel_cleaned.parquet"),
        "bitemporal_joined": str(data_dir / "bitemporal_joined.parquet"),
        "history": str(out / "history.jsonl"),
        "dashboard": str(dashboard_path),
        "contract": str(contract_path),
        "lineage": lineage_path,
        "repair_audit": str(out / "repair_audit.jsonl"),
        "lake": str(out / "lake"),
        "lake_catalog": str(lake_catalog_path),
        "schema_registry": str(schema_ui_path),
        "alerts": str(alert_log_path),
        "alert_state": str(alert_state_path),
        "benchmark": str(out / "benchmark.json"),
        "validation_status": [r.status for r in all_reports],
        "cleaning_na_after_pct": clean_result.report.na_after_pct,
        "freshness_status": freshness.status,
        "rule_config_demo": {
            "default": daily_reports[0].status,
            "configured": configured_daily.status,
        },
    }
