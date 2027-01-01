#!/usr/bin/env python3
"""Registry-driven, bounded execution scheduler for 33 collection domains."""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from pathlib import Path

REGISTRY = Path("data/research/33-domain-collector-integration-registry.json")
STATES = ("PENDING", "RUNNING", "PASS", "PARTIAL", "EMPTY", "FAILED", "BLOCKED")

ADAPTERS = {
    "scripts/collect_baostock_corporate_actions.py": ("date_year", ["--source", "eastmoney"], "--output"),
    "scripts/collect_cninfo_announcements.py": ("date_range", [], "--output"),
    "scripts/collect_margin_financing_history.py": ("calendar", [], "--output-dir"),
    "scripts/collect_block_trade_history.py": ("calendar", [], "--output-dir"),
    "scripts/collect_lhb_institutional_history.py": ("date_range", [], "--output-dir"),
    "scripts/collect_share_capital_free_float_history.py": ("codes_range", [], "--output-dir"),
    "scripts/collect_policy_news_original_source_archive.py": ("feeds", ["--archive-articles"], "--output-dir"),
    "scripts/collect_insider_management_share_trade_history.py": ("codes", [], "--output-dir"),
    "scripts/collect_research_visits_history.py": ("date_range", [], "--output-dir"),
    "scripts/collect_index_constituents_weights_history.py": ("index_codes", [], "--output-dir"),
    "scripts/collect_market_daily_breadth_sentiment_history.py": ("dates", [], "--output-dir"),
    "scripts/collect_macro_economic_time_series.py": ("output_only", [], "--output-dir"),
    "scripts/collect_industry_commodity_price_inventory.py": ("trade_date", [], "--output-dir"),
    "scripts/collect_historical_price_limit_st_rules.py": ("build_inputs", ["--build-inputs-from-baostock"], "--output-dir"),
    "scripts/collect_pledge_reduction_unlocks_history.py": ("date_range", [], "--output-dir"),
    "scripts/collect_historical_suspension_resumption.py": ("date_range", ["--resume"], "--output-dir"),
    "scripts/collect_shareholder_top10_history.py": ("quarters", [], "--output-dir"),
    "scripts/collect_institutional_fund_holdings_history.py": ("year_range", [], "--output-dir"),
    "scripts/collect_company_operating_evidence_cninfo.py": ("date_range", [], "--output-dir"),
    "scripts/collect_announcement_correction_restatement_history.py": ("date_range", [], "--output-dir"),
    "scripts/collect_security_lifecycle_control_events_cninfo.py": ("date_range", [], "--output-dir"),
}


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_registry(path: Path = REGISTRY) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def create_plan(root: Path, registry: dict, start: str, end: str, shard_count: int, bounded: bool) -> dict:
    tasks = []
    entrypoints = set()
    for item in sorted(registry["items"], key=lambda value: value["dataset_id"]):
        entrypoint = item["collectors"][0]["entrypoint"]
        entrypoints.update(c["entrypoint"] for c in item["collectors"])
        domain = root / item["dataset_id"]
        paths = {
            "root": str(domain),
            "raw": str(domain / "raw"),
            "normalized": str(domain / "normalized"),
            "manifest": str(domain / "manifest"),
            "logs": str(domain / "logs"),
            "checkpoint": str(domain / "checkpoint.json"),
        }
        for name in ("raw", "normalized", "manifest", "logs"):
            (domain / name).mkdir(parents=True, exist_ok=True)
        status = "PENDING"
        reason = None
        if not Path(entrypoint).is_file():
            status, reason = "BLOCKED", "BLOCKED_INPUT_MISSING: collector entrypoint missing"
        elif entrypoint not in ADAPTERS:
            status, reason = "BLOCKED", "BLOCKED_INPUT_MISSING: verified parameter adapter missing"
        tasks.append({
            "dataset_id": item["dataset_id"],
            "acceptance_tier": item["acceptance_tier"],
            "entrypoint": entrypoint,
            "status": status,
            "reason": reason,
            "start": start,
            "end": end,
            "shard_count": shard_count,
            "bounded": bounded,
            "paths": paths,
        })
    return {
        "schema": "longxing.33-domain-unified-task-plan.v2",
        "created_at": now(),
        "registered_domains": len(tasks),
        "collector_entries": len(entrypoints),
        "bounded": bounded,
        "states": list(STATES),
        "tasks": tasks,
    }


def load_checkpoint(task: dict) -> dict:
    path = Path(task["paths"]["checkpoint"])
    if path.is_file():
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(payload, dict):
                return payload
        except json.JSONDecodeError:
            pass
    return {"dataset_id": task["dataset_id"], "status": "PENDING", "completed_shards": [], "attempts": 0}


def save_checkpoint(task: dict, payload: dict) -> None:
    write_text(Path(task["paths"]["checkpoint"]), json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


def prepare_inputs(task: dict) -> dict[str, Path]:
    directory = Path(task["paths"]["root"]) / "inputs"
    directory.mkdir(parents=True, exist_ok=True)
    values: dict[str, Path] = {}
    dates = directory / "dates.txt"
    write_text(dates, f"{task['start']}\n{task['end']}\n")
    values["dates"] = dates
    calendar = directory / "calendar.csv"
    write_text(calendar, "date\n" + task["start"] + "\n" + task["end"] + "\n")
    values["calendar"] = calendar
    codes = directory / "codes.txt"
    write_text(codes, "600000\n000001\n")
    values["codes"] = codes
    quarters = directory / "quarters.txt"
    write_text(quarters, "20260930\n")
    values["quarters"] = quarters
    indexes = directory / "index-codes.txt"
    write_text(indexes, "000300\n")
    values["indexes"] = indexes
    feeds = directory / "feeds.txt"
    write_text(feeds, "https://www.gov.cn/zhengce/zuixin/ZUIXINZHENGCE.json\n")
    values["feeds"] = feeds
    return values


def build_command(task: dict, formal_root: Path) -> list[str] | None:
    adapter = ADAPTERS.get(task["entrypoint"])
    if adapter is None:
        return None
    kind, extra_args, output_flag = adapter
    inputs = prepare_inputs(task)
    command = ["python", task["entrypoint"]]
    if kind in ("date_range",):
        command += ["--start-date", task["start"].replace("-", ""), "--end-date", task["end"].replace("-", "")]
    elif kind == "calendar":
        command += ["--calendar", str(inputs["calendar"])]
    elif kind == "dates":
        command += ["--dates-file", str(inputs["dates"])]
    elif kind == "codes_range":
        command += ["--codes-file", str(inputs["codes"]), "--start-date", task["start"].replace("-", ""), "--end-date", task["end"].replace("-", "")]
    elif kind == "codes":
        command += ["--codes-file", str(inputs["codes"])]
    elif kind == "quarters":
        command += ["--securities-file", str(inputs["codes"]), "--quarters-file", str(inputs["quarters"])]
    elif kind == "index_codes":
        command += ["--index-codes-file", str(inputs["indexes"])]
    elif kind == "feeds":
        command += ["--feeds-file", str(inputs["feeds"])]
    elif kind == "year_range":
        command += ["--start-year", task["start"][:4], "--end-year", task["end"][:4]]
    elif kind == "date_year":
        command += ["--start-year", task["start"][:4], "--end-year", task["end"][:4]]
    elif kind == "trade_date":
        command += ["--trade-date", task["end"].replace("-", "")]
    elif kind == "build_inputs":
        command += ["--start-date", task["start"].replace("-", ""), "--end-date", task["end"].replace("-", "")]
    elif kind == "output_only":
        pass
    for arg in extra_args:
        command.append(arg.format(formal_root=str(formal_root)))
    if task["entrypoint"] in {
        "scripts/collect_cninfo_announcements.py",
        "scripts/collect_company_operating_evidence_cninfo.py",
        "scripts/collect_announcement_correction_restatement_history.py",
        "scripts/collect_security_lifecycle_control_events_cninfo.py",
        "scripts/collect_industry_commodity_price_inventory.py",
        "scripts/collect_baostock_corporate_actions.py",
        "scripts/collect_historical_price_limit_st_rules.py",
    }:
        command += ["--contract-artifact-root", str(formal_root)]
    if task["entrypoint"] == "scripts/collect_industry_commodity_price_inventory.py":
        command += ["--profit-pool-artifact-root", str(formal_root)]
    if kind in ("date_range", "trade_date", "calendar", "codes", "codes_range", "quarters", "index_codes", "feeds", "year_range", "date_year", "build_inputs", "output_only"):
        command += [output_flag, task["paths"]["raw"]]
    return command


def execute_task(task: dict, formal_root: Path, retries: int, timeout: int, delay: float) -> dict:
    checkpoint = load_checkpoint(task)
    if checkpoint["status"] == "PASS":
        task["status"] = "PASS"
        task["resumed"] = True
        return task
    task["status"] = "RUNNING"
    save_checkpoint(task, {**checkpoint, "status": "RUNNING", "started_at": now()})
    command = build_command(task, formal_root)
    if command is None:
        task["status"], task["reason"] = "BLOCKED", "BLOCKED_INPUT_MISSING: parameter adapter unavailable"
        save_checkpoint(task, {**checkpoint, "status": "BLOCKED", "reason": task["reason"]})
        return task
    log = Path(task["paths"]["logs"]) / "collector.log"
    last_error = ""
    for attempt in range(1, retries + 1):
        try:
            result = subprocess.run(command, text=True, capture_output=True, timeout=timeout)
            write_text(log, result.stdout + "\n" + result.stderr)
            if result.returncode == 0:
                task["status"] = "PASS"
                save_checkpoint(task, {**checkpoint, "status": "PASS", "attempts": attempt, "completed_at": now(), "command": command})
                return task
            last_error = f"exit={result.returncode}; {result.stderr[-500:]}"
        except subprocess.TimeoutExpired as exc:
            last_error = f"timeout={timeout}; {type(exc).__name__}"
            write_text(log, last_error)
        save_checkpoint(task, {**checkpoint, "status": "FAILED", "attempts": attempt, "last_error": last_error})
        if attempt < retries:
            time.sleep(delay)
    task["status"], task["reason"] = "FAILED", last_error
    save_checkpoint(task, {**checkpoint, "status": "FAILED", "attempts": retries, "last_error": last_error})
    return task


def run_plan(plan: dict, formal_root: Path, execute: bool, workers: int, retries: int, timeout: int, delay: float) -> dict:
    if execute:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = {
                pool.submit(execute_task, task, formal_root, retries, timeout, delay): task
                for task in plan["tasks"] if task["status"] not in ("PASS", "BLOCKED")
            }
            for future in as_completed(futures):
                futures[future].update(future.result())
    plan["counts"] = {state: sum(task["status"] == state for task in plan["tasks"]) for state in STATES}
    plan["completed_at"] = now()
    return plan


def write_reports(plan: dict, output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    (output / "33-domain-unified-task-plan.json").write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    lines = ["# 33域统一采集任务计划", "", f"- 注册域：{plan['registered_domains']}", f"- 采集入口：{plan['collector_entries']}"]
    lines += [f"| {t['dataset_id']} | {t['entrypoint']} | {t['status']} | {t.get('reason', '—')} |" for t in plan["tasks"]]
    (output / "33-domain-unified-task-plan.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="1990-01-01")
    parser.add_argument("--end", default=date.today().isoformat())
    parser.add_argument("--shards", type=int, default=20)
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/collectors"))
    parser.add_argument("--plan-dir", type=Path, default=Path("reports/33-domain-task-plan"))
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--delay", type=float, default=1.0)
    args = parser.parse_args()
    plan = create_plan(args.output_dir, load_registry(), args.start, args.end, args.shards, args.bounded)
    plan = run_plan(plan, args.output_dir, args.execute, args.workers, args.retries, args.timeout, args.delay)
    write_reports(plan, args.plan_dir)
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    if args.execute:
        return 0 if plan["counts"]["PASS"] == plan["registered_domains"] else 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
