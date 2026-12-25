"""Command line interface for aqdata-quality."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import pandas as pd

from .catalog.inventory import build_inventory, write_inventory
from .cleaning import CleaningPolicy, clean_panel
from .contracts.rules import RuleConfig
from .demo import run_demo
from .freshness import FreshnessChecker, FreshnessSpec
from .reporting import write_dashboard, write_html_report
from .reporting.schema_ui import write_schema_ui
from .alerts import (
    AlertDispatcher,
    DurableAlertDispatcher,
    LogChannel,
    WebhookChannel,
    evaluate_history,
    load_alert_rules,
)
from .service import (
    default_service,
    load_schedules,
    make_api_server,
    render_airflow_dag,
    render_crontab,
    render_kubernetes_cronjob,
)
from .benchmark import run_benchmark
from .orchestration import ApprovalStore
from .run import RunManifestBuilder
from .validators import check_minute_frame, check_tick_frame, scan_daily_path

_DATE_CANDIDATES = ("Date", "trade_date", "date", "ann_date", "end_date")


def _write_json(obj, path: str | None) -> None:
    if not path:
        return
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def _iter_parquet(input_path: str):
    p = Path(input_path)
    if p.is_dir():
        yield from sorted(p.rglob("*.parquet"))
    else:
        yield p


def _resolve_expected(args) -> list[str] | None:
    raw = getattr(args, "expected_dates", None)
    if not raw:
        return None
    return [x.strip() for x in str(raw).split(",") if x.strip()]


def _load_rules(path: str) -> RuleConfig | None:
    if not path:
        return None
    with open(path, encoding="utf-8") as f:
        return RuleConfig.from_dict(json.load(f))


def cmd_demo(args) -> int:
    result = run_demo(args.out_dir)
    print(json.dumps(result, ensure_ascii=False, indent=1))
    print("\nDemo report:")
    print(f"  HTML : {result['html']}")
    print(f"  JSON : {result['json']}")
    print(f"  Data : {result['out_dir']}/demo_data")
    print(f"  Manifest: {result['manifest']}")
    return 0


def cmd_validate(args) -> int:
    expected = _resolve_expected(args)
    rules = _load_rules(args.rules)
    builder = RunManifestBuilder("validate") if args.manifest else None
    reports = []

    def run_validate():
        for path in _iter_parquet(args.input):
            code = path.stem
            if args.dataset == "stock_daily":
                report = scan_daily_path(
                    str(path), code=code, engine=args.engine, rules=rules
                )
            elif args.dataset in ("min1_bars", "min30_bars", "min30_adj"):
                from .contracts.spec import PRESETS
                df = pd.read_parquet(path)
                report = check_minute_frame(
                    df,
                    code=code,
                    spec=PRESETS[args.dataset],
                    expected_dates=expected,
                    traded_dates=expected,
                    rules=rules,
                )
            elif args.dataset == "tick_tdx":
                df = pd.read_parquet(path)
                dates = expected or sorted(
                    pd.to_datetime(df["date"], errors="coerce")
                    .dropna().dt.strftime("%Y-%m-%d").unique().tolist()
                )
                universe = args.universe_size or int(df["code"].nunique())
                report = check_tick_frame(df, dates, universe, rules=rules)
            else:
                raise SystemExit(f"unknown dataset: {args.dataset}")
            reports.append(report)
            issues = "; ".join(
                f"{i.check}({i.severity}:{i.count})" for i in report.issues
            ) or "-"
            print(f"{report.dataset:12} {report.partition:10} {report.rows:8d} "
                  f"{report.status:6} {issues}")

    if builder:
        with builder.stage("validate") as stage:
            run_validate()
            stage.summary = {
                "reports": len(reports),
                "fatal": sum(1 for r in reports if r.fatal),
                "warnings": sum(1 for r in reports if r.warnings),
            }
    else:
        run_validate()

    payload = [r.to_dict() for r in reports]
    _write_json(payload, args.out)
    if args.html:
        status = "fatal" if any(r.fatal for r in reports) else (
            "warn" if any(r.warnings for r in reports) else "ok"
        )
        rows = []
        for r in reports:
            issues = "; ".join(
                f"{i.check}({i.severity}:{i.count})" for i in r.issues
            ) or "-"
            rows.append([r.dataset, r.partition, r.rows, r.status, issues])
        write_html_report(
            args.html,
            "aqdata-quality validation report",
            [{
                "title": "Validation results",
                "status": status,
                "columns": ["dataset", "partition", "rows", "status", "issues"],
                "rows": rows,
            }],
            subtitle=f"Input: {args.input}",
        )
    if builder:
        if args.out:
            builder.add_artifact("validation_json", args.out, "json", rows=len(reports))
        if args.html:
            builder.add_artifact("validation_html", args.html, "html")
        builder.write(args.manifest)
    return 1 if any(r.fatal for r in reports) else 0


def cmd_clean(args) -> int:
    policy = CleaningPolicy()
    if args.policy:
        with open(args.policy, encoding="utf-8") as f:
            policy = CleaningPolicy.from_dict(json.load(f))
    builder = RunManifestBuilder("clean") if args.manifest else None

    def run_clean():
        df = pd.read_parquet(args.input)
        result = clean_panel(
            df,
            policy=policy,
            date_col=args.date_col,
            code_col=args.code_col,
        )
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(out.suffix + ".tmp")
        result.df.to_parquet(tmp, index=False)
        os.replace(tmp, out)
        _write_json(result.report.to_dict(), args.report)
        print(result.report.to_table())
        print(f"\ncleaned: {out}")
        if args.report:
            print(f"report : {args.report}")
        return result

    if builder:
        with builder.stage("clean") as stage:
            result = run_clean()
            stage.summary = {
                "rows": result.report.rows,
                "columns_changed": result.report.columns_changed,
                "nonfinite_fixed": result.report.nonfinite_fixed,
                "na_after_pct": round(result.report.na_after_pct, 4),
            }
        builder.add_artifact("cleaned_panel", args.output, "parquet", rows=result.report.rows)
        if args.report:
            builder.add_artifact("cleaning_report", args.report, "json")
        builder.write(args.manifest)
    else:
        run_clean()
    return 0


def cmd_health(args) -> int:
    specs = []
    for path in _iter_parquet(args.input):
        try:
            import pyarrow.parquet as pq
            cols = pq.ParquetFile(path).schema_arrow.names
        except Exception:
            continue
        date_col = next((c for c in _DATE_CANDIDATES if c in cols), None)
        if date_col is None:
            continue
        specs.append(FreshnessSpec(path.stem, path, date_col, args.max_lag_td))
    report = FreshnessChecker().check(specs, args.expected_date)
    for item in report.items:
        print(f"{item.name:28} last={item.last_date or '-':10} "
              f"lag={str(item.lag_td):>4} status={item.status}")
    _write_json(report.to_dict(), args.out)
    if args.html:
        rows = [
            [i.name, i.last_date, i.expected_date, i.lag_td, i.status]
            for i in report.items
        ]
        write_html_report(
            args.html,
            "aqdata-quality freshness report",
            [{
                "title": "Freshness SLA",
                "status": report.status,
                "columns": ["dataset", "last date", "expected", "lag (trading days)", "status"],
                "rows": rows,
            }],
            subtitle=f"Input: {args.input}",
        )
    if args.strict and report.status != "ok":
        return 1
    return 0


def cmd_dashboard(args) -> int:
    path = write_dashboard(
        args.history, args.out, title=args.title,
        interactive=not getattr(args, "no_filter", False),
    )
    print(path)
    return 0


def cmd_schema_ui(args) -> int:
    path = write_schema_ui(args.registry, args.out, title=args.title)
    print(path)
    return 0


def cmd_alerts(args) -> int:
    from .reporting.history import HistoryStore
    channels = []
    if args.log:
        channels.append(LogChannel(args.log))
    if args.webhook_url:
        channels.append(WebhookChannel(args.webhook_url))
    if args.state:
        dispatcher = DurableAlertDispatcher(
            channels, args.state,
            max_attempts=args.max_attempts,
            base_delay=args.base_delay,
            dry_run=args.dry_run,
        )
        if args.retry_pending:
            records_out = dispatcher.retry_pending()
            print(json.dumps({
                "retried": len(records_out),
                "dry_run": bool(args.dry_run),
                "pending": len(dispatcher.pending()),
                "dead_letters": len(dispatcher.dead_letters()),
                "statuses": sorted({r.get("status", "") for r in records_out}),
            }, ensure_ascii=False))
            return 0
        if not args.history or not args.rules:
            print("alerts: --history and --rules are required unless --retry-pending is used")
            return 2
        records = HistoryStore(args.history).load()
        rules = load_alert_rules(args.rules)
        events = evaluate_history(records, rules)
        records_out = dispatcher.dispatch(events)
        print(json.dumps({
            "records": len(records),
            "rules": len(rules),
            "events": len(events),
            "dispatches": len(records_out),
            "dry_run": bool(args.dry_run),
            "pending": len(dispatcher.pending()),
            "dead_letters": len(dispatcher.dead_letters()),
            "statuses": sorted({r.get("status", "") for r in records_out}),
        }, ensure_ascii=False))
        return 0
    if args.retry_pending:
        print("alerts: --retry-pending requires --state")
        return 2
    if not args.history or not args.rules:
        print("alerts: --history and --rules are required")
        return 2
    records = HistoryStore(args.history).load()
    rules = load_alert_rules(args.rules)
    events = evaluate_history(records, rules)
    records_out = AlertDispatcher(channels, dry_run=args.dry_run).dispatch(events)
    print(json.dumps({
        "records": len(records),
        "rules": len(rules),
        "events": len(events),
        "dispatches": len(records_out),
        "dry_run": bool(args.dry_run),
        "statuses": sorted({r["status"] for r in records_out}),
    }, ensure_ascii=False))
    return 0


def cmd_benchmark(args) -> int:
    engines = [x.strip() for x in args.engines.split(",") if x.strip()] or None
    result = run_benchmark(
        files=args.files,
        rows_per_file=args.rows,
        engines=engines,
        out_json=args.out,
        profile_memory=not getattr(args, "no_memory_profile", False),
    )
    for row in result["engines"]:
        print(
            f"{row['engine']:8s} ok={row['ok']} rows={row['rows']} "
            f"seconds={row['seconds']} rows/s={row['rows_per_second']}"
        )
    if args.out:
        print(args.out)
    return 0


def cmd_approvals(args) -> int:
    store = ApprovalStore(args.store)
    if args.approve:
        rec = store.approve(args.pipeline, args.approve, args.approver, args.comment)
        print(json.dumps(rec, ensure_ascii=False))
        return 0
    if args.reject:
        rec = store.reject(args.pipeline, args.reject, args.approver, args.comment)
        print(json.dumps(rec, ensure_ascii=False))
        return 0
    print(json.dumps(store.list_all(), ensure_ascii=False, indent=1))
    return 0


def cmd_scheduler(args) -> int:
    schedules = load_schedules(args.config)
    if not schedules:
        print("scheduler: no schedules in config")
        return 2
    if args.format == "crontab":
        text = render_crontab(schedules)
    elif args.format == "kubernetes":
        first = schedules[0]
        text = render_kubernetes_cronjob(
            first,
            name=args.name or first.name,
            image=args.image,
            namespace=args.namespace,
        )
    elif args.format == "airflow":
        text = render_airflow_dag(schedules, dag_id=args.dag_id)
    else:
        print(f"scheduler: unsupported format {args.format!r}")
        return 2
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
        print(str(out))
    else:
        print(text, end="")
    return 0


def cmd_serve(args) -> int:
    service = default_service(
        store_path=args.jobs_store,
        allowed_roots=args.allowed_root or None,
    )
    server = make_api_server(
        service, host=args.host, port=args.port, api_token=args.token or None,
    )
    host, port = server.server_address[0], server.server_address[1]
    print(f"aqdata-quality API listening on http://{host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def cmd_inventory(args) -> int:
    records = build_inventory([args.input])
    paths = write_inventory(records, args.out_dir)
    for r in records:
        print(f"{r.name:28} rows={r.rows:8d} cols={r.cols:3d} "
              f"{r.date_min}~{r.date_max} {r.status}")
    print(json.dumps(paths, ensure_ascii=False))
    return 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="aqdq",
        description="Point-in-time data quality gate and semantic cleaning toolkit.",
    )
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("demo", help="Generate synthetic dirty data and a complete HTML report")
    p.add_argument("--out-dir", default="demo_output")
    p.set_defaults(func=cmd_demo)

    p = sub.add_parser("validate", help="Validate parquet file(s)")
    p.add_argument("--input", required=True)
    p.add_argument("--dataset", required=True,
                   choices=["stock_daily", "min1_bars", "min30_bars", "min30_adj", "tick_tdx"])
    p.add_argument("--expected-dates", default="", help="comma-separated YYYY-MM-DD")
    p.add_argument("--universe-size", type=int, default=0)
    p.add_argument("--rules", default="", help="JSON rule-config file")
    p.add_argument("--engine", default="auto", choices=["auto", "pandas", "polars", "duckdb"],
                   help="daily parquet scan engine")
    p.add_argument("--out", default="", help="JSON output path")
    p.add_argument("--html", default="", help="HTML output path")
    p.add_argument("--manifest", default="", help="run manifest JSON output path")
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("clean", help="Clean a (date, code) parquet panel")
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--policy", default="", help="JSON CleaningPolicy file")
    p.add_argument("--report", default="", help="JSON cleaning report path")
    p.add_argument("--date-col", default="Date")
    p.add_argument("--code-col", default="stock_code")
    p.add_argument("--manifest", default="", help="run manifest JSON output path")
    p.set_defaults(func=cmd_clean)

    p = sub.add_parser("health", help="Check freshness of parquet datasets")
    p.add_argument("--input", required=True)
    p.add_argument("--expected-date", required=True)
    p.add_argument("--max-lag-td", type=int, default=3)
    p.add_argument("--out", default="", help="JSON output path")
    p.add_argument("--html", default="", help="HTML output path")
    p.add_argument("--strict", action="store_true")
    p.set_defaults(func=cmd_health)

    p = sub.add_parser("dashboard", help="Render an HTML dashboard from run history JSONL")
    p.add_argument("--history", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--title", default="aqdata-quality dashboard")
    p.add_argument("--no-filter", action="store_true", help="disable client-side filtering")
    p.set_defaults(func=cmd_dashboard)

    p = sub.add_parser("schema-ui", help="Render an interactive schema registry HTML UI")
    p.add_argument("--registry", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--title", default="aqdata-quality schema registry")
    p.set_defaults(func=cmd_schema_ui)

    p = sub.add_parser("alerts", help="Evaluate alert rules against run history")
    p.add_argument("--history", default="")
    p.add_argument("--rules", default="")
    p.add_argument("--log", default="", help="append alert events to a JSONL file")
    p.add_argument("--webhook-url", default="", help="optional webhook URL")
    p.add_argument("--state", default="", help="durable delivery state JSON")
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--base-delay", type=float, default=0.0)
    p.add_argument("--retry-pending", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.set_defaults(func=cmd_alerts)

    p = sub.add_parser("benchmark", help="Benchmark pandas / Polars / DuckDB daily scans")
    p.add_argument("--files", type=int, default=4)
    p.add_argument("--rows", type=int, default=500)
    p.add_argument("--engines", default="", help="comma-separated engines; default all available")
    p.add_argument("--out", default="", help="optional JSON output path")
    p.add_argument("--no-memory-profile", action="store_true",
                   help="disable tracemalloc peak memory profiling")
    p.set_defaults(func=cmd_benchmark)

    p = sub.add_parser("approvals", help="Inspect / approve / reject workflow approvals")
    p.add_argument("--store", required=True)
    p.add_argument("--pipeline", default="pipeline")
    p.add_argument("--approve", default="")
    p.add_argument("--reject", default="")
    p.add_argument("--approver", default="")
    p.add_argument("--comment", default="")
    p.set_defaults(func=cmd_approvals)

    p = sub.add_parser("scheduler", help="Render schedule definitions for external schedulers")
    p.add_argument("--config", required=True, help="schedule JSON file")
    p.add_argument("--format", default="crontab",
                   choices=["crontab", "kubernetes", "airflow"])
    p.add_argument("--out", default="")
    p.add_argument("--name", default="")
    p.add_argument("--image", default="aqdata-quality:latest")
    p.add_argument("--namespace", default="default")
    p.add_argument("--dag-id", default="aqdata_quality")
    p.set_defaults(func=cmd_scheduler)

    p = sub.add_parser("serve", help="Run the local HTTP job API")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--jobs-store", default="jobs.json")
    p.add_argument("--allowed-root", action="append", default=[],
                   help="repeatable path allowlist root for validate jobs")
    p.add_argument("--token", default="", help="optional X-API-Key token")
    p.set_defaults(func=cmd_serve)

    p = sub.add_parser("inventory", help="Build a parquet inventory")
    p.add_argument("--input", required=True)
    p.add_argument("--out-dir", required=True)
    p.set_defaults(func=cmd_inventory)
    return ap


def main(argv=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":
    raise SystemExit(main())
