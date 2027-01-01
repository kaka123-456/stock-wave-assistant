#!/usr/bin/env python3
"""Registry-driven task planning and bounded execution for the 33 data domains."""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Iterable


STATES = {"PENDING", "RUNNING", "PASS", "PARTIAL", "EMPTY", "FAILED", "BLOCKED"}
REGISTRY = Path("data/research/33-domain-collector-integration-registry.json")


ADAPTERS: dict[str, dict[str, object]] = {
    "scripts/collect_baostock_corporate_actions.py": {"kind": "date_year", "args": ["--source", "eastmoney", "--contract-artifact-root", "{formal_root}"], "output": "--output"},
    "scripts/collect_cninfo_announcements.py": {"kind": "date_range", "args": ["--contract-artifact-root", "{formal_root}"], "output": "--output"},
    "scripts/collect_margin_financing_history.py": {"kind": "calendar", "args": [], "output": "--output-dir"},
    "scripts/collect_block_trade_history.py": {"kind": "calendar", "args": [], "output": "--output-dir"},
    "scripts/collect_lhb_institutional_history.py": {"kind": "date_range", "args": [], "output": "--output-dir"},
    "scripts/collect_share_capital_free_float_history.py": {"kind": "codes_range", "args": [], "output": "--output-dir"},
    "scripts/collect_policy_news_original_source_archive.py": {"kind": "feeds", "args": ["--archive-articles"], "output": "--output-dir"},
    "scripts/collect_insider_management_share_trade_history.py": {"kind": "codes", "args": [], "output": "--output-dir"},
    "scripts/collect_research_visits_history.py": {"kind": "date_range", "args": [], "output": "--output-dir"},
    "scripts/collect_index_constituents_weights_history.py": {"kind": "index_codes", "args": [], "output": "--output-dir"},
    "scripts/collect_market_daily_breadth_sentiment_history.py": {"kind": "dates", "args": [], "output": "--output-dir"},
    "scripts/collect_macro_economic_time_series.py": {"kind": "output_only", "args": [], "output": "--output-dir"},
    "scripts/collect_industry_commodity_price_inventory.py": {"kind": "trade_date", "args": ["--contract-artifact-root", "{formal_root}", "--profit-pool-artifact-root", "{formal_root}"], "output": "--output-dir"},
    "scripts/collect_historical_price_limit_st_rules.py": {"kind": "build_inputs", "args": ["--build-inputs-from-baostock", "--contract-artifact-root", "{formal_root}"], "output": "--output-dir"},
    "scripts/collect_pledge_reduction_unlocks_history.py": {"kind": "date_range", "args": [], "output": "--output-dir"},
    "scripts/collect_historical_suspension_resumption.py": {"kind": "date_range", "args": ["--resume"], "output": "--output-dir"},
    "scripts/collect_shareholder_top10_history.py": {"kind": "quarters", "args": [], "output": "--output-dir"},
    "scripts/collect_institutional_fund_holdings_history.py": {"kind": "year_range", "args": [], "output": "--output-dir"},
    "scripts/collect_company_operating_evidence_cninfo.py": {"kind": "date_range", "args": ["--contract-artifact-root", "{formal_root}"], "output": "--output-dir"},
    "scripts/collect_announcement_correction_restatement_history.py": {"kind": "date_range", "args": ["--contract-artifact-root", "{formal_root}"], "output": "--output-dir"},
    "scripts/collect_security_lifecycle_control_events_cninfo.py": {"kind": "date_range", "args": ["--contract-artifact-root", "{formal_root}"], "output": "--output-dir"},
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_registry(path: Path = REGISTRY) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def split_domain(items: list[dict], shard_count: int) -> list[dict]:
    if shard_count < 1:
        raise ValueError("shard_count must be positive")
    chunks: list[list[dict]] = [[] for _ in range(shard_count)]
    for index, item in enumerate(sorted(items, key=lambda value: value["dataset_id"])):
        chunks[index % shard_count].append(item)
    return [{"shard_index": index, "domains": chunk} for index, chunk in enumerate(chunks)]


def write_input(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def create_task_plan(
    registry: dict,
    root: Path,
    *,
    start: str,
    end: str,
    shard_count: int,
    bounded: bool,
) -> dict:
    plan_tasks: list[dict] = []
    entrypoints: set[str] = set()
    for item in sorted(registry["items"], key=lambda value: value["dataset_id"]):
        dataset_id = item["dataset_id"]
        domain_dir = root / dataset_id
        raw_dir = domain_dir / "raw"
        normalized_dir = domain_dir / "normalized"
        manifest_dir = domain_dir / "manifest"
        log_dir = domain_dir / "logs"
        for directory in (raw_dir, normalized_dir, manifest_dir, log_dir):
            directory.mkdir(parents=True, exist_ok=True)
        collector = item["collectors"][0]
        entrypoint = collector["entrypoint"]
        entrypoints.update(
            binding["entrypoint"]
            for binding in item["collectors"]
            if isinstance(binding, dict) and isinstance(binding.get("entrypoint"), str)
        )
        state = "PENDING"
        reason = None
        if not Path(entrypoint).is_file():
            state = "BLOCKED"
            reason = "BLOCKED_INPUT_MISSING: collector entrypoint file is missing"
        elif entrypoint not in ADAPTERS:
            state = "BLOCKED"
            reason = "BLOCKED_INPUT_MISSING: no verified parameter adapter for entrypoint"
        plan_tasks.append({
            "dataset_id": dataset_id,
            "acceptance_tier": item["acceptance_tier"],
            "entrypoint": entrypoint,
            "status": state,
            "reason": reason,
            "start": start,
            "end": end,
            "shards": shard_count,
            "bounded": bounded,
            "paths": {
                "root": str(domain_dir),
                "raw": str(raw_dir),
                "normalized": str(normalized_dir),
                "manifest": str(manifest_dir),
                "logs": str(log_dir),
                "checkpoint": str(domain_dir / "checkpoint.json"),
            },
        })
    return {
        "schema": "longxing.33-domain-unified-task-plan.v1",
        "created_at": utc_now(),
        "registered_domains": len(plan_tasks),
        "collector_entries": len(entrypoints),
        "states": sorted(STATES),
        "bounded": bounded,
        "task_count": len(plan_tasks),
        "tasks": plan_tasks,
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
    return {"dataset_id": task["dataset_id"], "status": "PENDING", "attempts": 0, "completed_shards": []}


def save_checkpoint(task: dict, payload: dict) -> None:
    path = Path(task["paths"]["checkpoint"])
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def prepare_inputs(task: dict, start: str, end: str) -> dict[str, str] | None:
    adapter = ADAPTERS.get(task["entrypoint"])
    if adapter is None:
        return None
    kind = adapter["kind"]
    input_dir = Path(task["paths"]["root"]) / "inputs"
    input_dir.mkdir(parents=True, exist_ok=True)
    values: dict[str, str] = {}
    if kind in {"date_range", "lhb", "suspension", "calendar", "dates"}:
        date_file = input_dir / "dates.txt"
        write_input(date_file, f"{start}\n{end}\n")
        values["dates"] = str(date_file)
    if kind == "calendar":
        calendar = input_dir / "calendar.csv"
        write_input(calendar, "date\n" + start + "\n" + end + "\n")
        values["calendar"] = str(calendar)
    if kind in {"codes", "codes_range", "quarters", "index_codes"}:
        write_input(input_dir / "codes.txt", "600000\n000001\n")
        values["codes"] = str(input_dir / "codes.txt")
        write_input(input_dir / "quarters.txt", "20260930\n")
        values["quarters"] = str(input_dir / "quarters.txt")
        write_input(input_dir / "indexes.txt", "000300\n")
        values["indexes"] = str(input_dir / "indexes.txt")
    if kind == "feeds":
        write_input(input_dir / "feeds.txt", "https://www.gov.cn/zhengce/zuixin/ZUIXINZHENGCE.json\n")
        values["feeds"] = str(input_dir / "feeds.txt")
    return values


def build_command(task: dict, start: str, end: str, formal_root: Path) -> list[str] | None:
    entrypoint = task["entrypoint"]
    adapter = ADAPTERS.get(entrypoint)
    if adapter is None:
        return None
    inputs = prepare_inputs(task, start, end)
    if inputs is None:
        return None
    out = task["paths"]["raw"]
    kind = adapter["kind"]
    cmd = ["python", entrypoint]
    if kind in {"date_range", "lhb", "suspension"}:
        cmd += ["--start-date", start, "--end-date", end]
    elif kind == "calendar":
        cmd += ["--calendar", inputs["calendar"]]
    elif kind == "dates":
        cmd += ["--dates-file", inputs["dates"]]
    elif kind == "codes_range":
        cmd += ["--codes-file", inputs["codes"], "--start-date", start, "--end-date", end]
    elif kind == "codes":
        cmd += ["--codes-file", inputs["codes"]]
    elif kind == "quarters":
        cmd += ["--securities-file", inputs["codes"], "--quarters-file", inputs["quarters"]]
    elif kind == "index_codes":
        cmd += ["--index-codes-file", inputs["indexes"]]
    elif kind == "feeds":
        cmd += ["--feeds-file", inputs["feeds"], "--max-articles", "3"]
    elif kind == "year_range":
        cmd += ["--start-year", str(int(start[:4])), "--end-year", str(int(end[:4]))]
    elif kind == "trade_date":
        cmd += ["--trade-date", end]
    elif kind == "date_year":
        cmd += ["--start-year", str(int(start[:4])), "--end-year", str(int(end[:4]))]
    elif kind == "build_inputs":
        cmd += ["--start-date", start, "--end-date", end]

    for arg in adapter["args"]:
        cmd.append(arg.format(formal_root=str(formal_root)))
    output_flag = str(adapter["output"])
    if output_flag:
        cmd += [output_flag, out]
    return cmd


def execute_task(task: dict, start: str, end: str, formal_root: Path, retries: int, timeout: int, delay: float) -> dict:
    checkpoint = load_checkpoint(task)
    if checkpoint["status"] == "PASS":
        task["status"] = "PASS"
        task["resumed"] = True
        return task
    task["status"] = "RUNNING"
    save_checkpoint(task, {**checkpoint, "status": "RUNNING", "started_at": utc_now()})
    command = build_command(task, start, end, formal_root)
    if command is None:
        task["status"] = "BLOCKED"
        task["reason"] = "BLOCKED_INPUT_MISSING: parameter adapter unavailable"
        save_checkpoint(task, {**checkpoint, "status": "BLOCKED", "reason": task["reason"]})
        return task

    log_path = Path(task["paths"]["logs"]) / "collector.log"
    last_error = ""
    for attempt in range(1, retries + 1):
        try:
            result = subprocess.run(command, text=True, capture_output=True, timeout=timeout)
            log_path.write_text(result.stdout + "\n" + result.stderr, encoding="utf-8")
            if result.returncode == 0:
                task["status"] = "PASS"
                save_checkpoint(task, {
                    **checkpoint,
                    "status": "PASS",
                    "attempts": attempt,
                    "completed_at": utc_now(),
                    "command": command,
                })
                return task
            last_error = f"exit={result.returncode}; {result.stderr[-500:]}"
        except subprocess.TimeoutExpired as exc:
            last_error = f"timeout={timeout}; {type(exc).__name__}"
            log_path.write_text(last_error, encoding="utf-8")
        save_checkpoint(task, {**checkpoint, "status": "FAILED", "attempts": attempt, "last_error": last_error})
        if attempt < retries:
            time.sleep(delay)
    task["status"] = "FAILED"
    task["reason"] = last_error
    save_checkpoint(task, {**checkpoint, "status": "FAILED", "attempts": retries, "last_error": last_error})
    return task


def run_plan(plan: dict, *, formal_root: Path, execute: bool, workers: int, retries: int, timeout: int, delay: float) -> dict:
    if not execute:
        return plan
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = {
            pool.submit(
                execute_task, task, task["start"], task["end"], formal_root, retries, timeout, delay
            ): task
            for task in plan["tasks"]
            if task["status"] not in {"PASS", "BLOCKED"}
        }
        for future in as_completed(futures):
            result = future.result()
            task = futures[future]
            task.update(result)
    plan["completed_at"] = utc_now()
    plan["counts"] = {state: sum(task["status"] == state for task in plan["tasks"]) for state in sorted(STATES)}
    return plan


def write_plan(plan: dict, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "33-domain-unified-task-plan.json").write_text(
        json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    lines = ["# 33域统一采集任务计划", "", f"- 注册域：{plan['registered_domains']}", f"- 采集入口：{plan['collector_entries']}", ""]
    for task in plan["tasks"]:
        lines.append(f"| {task['dataset_id']} | {task['entrypoint']} | {task['status']} | {task.get('reason', '—')} |")
    (output_dir / "33-domain-unified-task-plan.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, default=REGISTRY)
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
    plan = create_task_plan(
        load_registry(args.registry), args.output_dir,
        start=args.start, end=args.end, shard_count=args.shards, bounded=args.bounded,
    )
    plan = run_plan(
        plan, formal_root=args.output_dir, execute=args.execute,
        workers=args.workers, retries=args.retries, timeout=args.timeout, delay=args.delay,
    )
    write_plan(plan, args.plan_dir)
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    return 0 if not args.execute or plan["counts"]["PASS"] == plan["registered_domains"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
