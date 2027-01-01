#!/usr/bin/env python3
"""Registry-driven, bounded execution scheduler for 33 collection domains."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from pathlib import Path

try:
    from scripts.validate_collector_artifact import validate
except ModuleNotFoundError:
    from validate_collector_artifact import validate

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

# The registry may list alternative collectors for a domain. Prefer the
# macro-series collector for its namesake domain; the industry collector
# independently owns the profit-pool and price/inventory domains.
ENTRYPOINT_OVERRIDES = {
    "macro_industry_market_time_series": "scripts/collect_macro_economic_time_series.py",
}


def select_collector(item: dict) -> dict:
    override = ENTRYPOINT_OVERRIDES.get(item["dataset_id"])
    candidates = [collector for collector in item["collectors"] if collector["entrypoint"] == override] if override else []
    return candidates[0] if candidates else max(item["collectors"], key=lambda collector: collector["pull_request"])


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_registry(path: Path = REGISTRY) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def append_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(text)


def required_input_names(entrypoint: str) -> tuple[str, ...]:
    adapter = ADAPTERS[entrypoint][0]
    return {
        "calendar": ("calendar",),
        "dates": ("dates",),
        "codes_range": ("codes",),
        "codes": ("codes",),
        "quarters": ("securities", "quarters"),
        "index_codes": ("indexes",),
        "feeds": ("feeds",),
    }.get(adapter, ())


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def create_plan(
    root: Path,
    registry: dict,
    start: str,
    end: str,
    shard_count: int,
    bounded: bool,
    *,
    inputs: dict | None = None,
    domain_ids: set[str] | None = None,
    acceptance_tier: str | None = None,
    resume: bool = False,
) -> dict:
    tasks = []
    entrypoints = set()
    for item in sorted(registry["items"], key=lambda value: value["dataset_id"]):
        if domain_ids and item["dataset_id"] not in domain_ids:
            continue
        if acceptance_tier and item["acceptance_tier"] != acceptance_tier:
            continue
        selected_collector = select_collector(item)
        entrypoint = selected_collector["entrypoint"]
        entrypoints.add(entrypoint)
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
        task = {
            "dataset_id": item["dataset_id"],
            "acceptance_tier": item["acceptance_tier"],
            "entrypoint": entrypoint,
            "collector_pull_request": selected_collector["pull_request"],
            "status": status,
            "reason": reason,
            "start": start,
            "end": end,
            "shard_count": shard_count,
            "bounded": bounded,
            "input_files": (inputs or {}).get(item["dataset_id"], {}),
            "resume": resume,
            "paths": paths,
        }
        if status == "PENDING":
            try:
                task["input_evidence"] = describe_inputs(task)
            except (FileNotFoundError, ValueError) as exc:
                task["status"], task["reason"] = "BLOCKED", str(exc)
        tasks.append(task)
    return {
        "schema": "longxing.33-domain-unified-task-plan.v2",
        "created_at": now(),
        "registered_domains": len(tasks),
        "registry_domains": len(registry["items"]),
        "collector_entries": len(entrypoints),
        "selected_entrypoints": sorted(entrypoints),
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
    path = Path(task["paths"]["checkpoint"])
    temporary = path.with_name(path.name + ".tmp")
    write_text(temporary, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(path)


def prepare_inputs(task: dict) -> dict[str, Path]:
    required = required_input_names(task["entrypoint"])
    supplied = task.get("input_files", {})
    values: dict[str, Path] = {}
    for name in required:
        candidate = supplied.get(name) if isinstance(supplied, dict) else None
        if isinstance(candidate, dict):
            candidate = candidate.get("path")
        if not isinstance(candidate, str) or not candidate.strip():
            raise FileNotFoundError(f"BLOCKED_INPUT_MISSING: {name} input file was not supplied")
        path = Path(candidate).expanduser().resolve()
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError(f"BLOCKED_INPUT_MISSING: {name} input file is missing or empty: {path}")
        if task.get("bounded"):
            validate_bounded_input(task, name, path)
        values[name] = path
    return values


def validate_bounded_input(task: dict, name: str, path: Path) -> None:
    limits = {
        "calendar": 8,
        "dates": 8,
        "codes": 2,
        "securities": 2,
        "quarters": 1,
        "indexes": 1,
        "feeds": 2,
    }
    if name == "calendar":
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames or "date" not in reader.fieldnames:
                raise ValueError("BLOCKED_INPUT_INVALID: calendar CSV requires a date column")
            values = [(row.get("date") or "").strip() for row in reader]
    else:
        values = [
            line.strip()
            for line in path.read_text(encoding="utf-8-sig").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        ]
    if not values:
        raise ValueError(f"BLOCKED_INPUT_INVALID: {name} input contains no values")
    if len(values) > limits[name]:
        raise ValueError(
            f"BLOCKED_INPUT_SCOPE: bounded {name} input has {len(values)} values; maximum is {limits[name]}"
        )
    if name in ("calendar", "dates"):
        window_start = date.fromisoformat(task["start"])
        window_end = date.fromisoformat(task["end"])
        for value in values:
            normalized = value.replace("-", "")
            if len(normalized) != 8 or not normalized.isdigit():
                raise ValueError(f"BLOCKED_INPUT_INVALID: invalid bounded {name} date {value!r}")
            input_date = date.fromisoformat(f"{normalized[:4]}-{normalized[4:6]}-{normalized[6:]}")
            if input_date < window_start or input_date > window_end:
                raise ValueError(f"BLOCKED_INPUT_SCOPE: {name} date {value!r} is outside the requested window")
    elif name == "codes":
        if any(not value.isdigit() or len(value) not in (5, 6) for value in values):
            raise ValueError("BLOCKED_INPUT_INVALID: security codes must be 5 or 6 digits")
    elif name == "securities":
        if any(len(value) != 8 or value[:2] not in ("sh", "sz", "bj") or not value[2:].isdigit() for value in values):
            raise ValueError("BLOCKED_INPUT_INVALID: securities must use sh/sz/bj plus a 6-digit code")
    elif name == "quarters":
        for value in values:
            if len(value) != 8 or not value.isdigit():
                raise ValueError(f"BLOCKED_INPUT_INVALID: invalid quarter date {value!r}")
            datetime.strptime(value, "%Y%m%d")
    elif name == "indexes":
        if any(not value.isdigit() or len(value) != 6 for value in values):
            raise ValueError("BLOCKED_INPUT_INVALID: index codes must be 6 digits")


def describe_inputs(task: dict) -> dict[str, dict]:
    supplied = task.get("input_files", {})
    paths = prepare_inputs(task)
    evidence = {}
    for name, path in paths.items():
        descriptor = supplied[name] if isinstance(supplied[name], dict) else {}
        digest = file_sha256(path)
        declared_hash = descriptor.get("sha256")
        if declared_hash is not None and declared_hash != digest:
            raise ValueError(f"BLOCKED_INPUT_INVALID: SHA-256 mismatch for {name} input file")
        evidence[name] = {
            "path": str(path),
            "size_bytes": path.stat().st_size,
            "sha256": digest,
            "source": descriptor.get("source"),
            "source_url": descriptor.get("source_url"),
        }
    return evidence


def build_command(task: dict, formal_root: Path) -> list[str] | None:
    adapter = ADAPTERS.get(task["entrypoint"])
    if adapter is None:
        return None
    kind, extra_args, output_flag = adapter
    inputs = prepare_inputs(task)
    command = [sys.executable, task["entrypoint"]]
    if kind in ("date_range",):
        date_format = (
            (lambda value: value)
            if "cninfo" in task["entrypoint"] or "correction" in task["entrypoint"]
            else (lambda value: value.replace("-", ""))
        )
        command += ["--start-date", date_format(task["start"]), "--end-date", date_format(task["end"])]
    elif kind == "calendar":
        command += ["--calendar", str(inputs["calendar"])]
    elif kind == "dates":
        command += ["--dates-file", str(inputs["dates"])]
    elif kind == "codes_range":
        command += ["--codes-file", str(inputs["codes"]), "--start-date", task["start"].replace("-", ""), "--end-date", task["end"].replace("-", "")]
    elif kind == "codes":
        command += ["--codes-file", str(inputs["codes"])]
    elif kind == "quarters":
        command += ["--securities-file", str(inputs["securities"]), "--quarters-file", str(inputs["quarters"])]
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
        command += ["--start-date", task["start"], "--end-date", task["end"]]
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
        if task.get("bounded"):
            command += ["--profit-pool-start-year", task["start"][:4], "--profit-pool-end-year", task["end"][:4]]
    if kind in ("date_range", "trade_date", "calendar", "codes", "codes_range", "quarters", "index_codes", "feeds", "year_range", "date_year", "build_inputs", "output_only"):
        command += [output_flag, task["paths"]["raw"]]
    bounded_args = {
        "scripts/collect_baostock_corporate_actions.py": ["--max-securities", "2"],
        "scripts/collect_cninfo_announcements.py": ["--max-pages", "1", "--page-size", "1"],
        "scripts/collect_company_operating_evidence_cninfo.py": ["--max-pages", "1", "--page-size", "1"],
        "scripts/collect_announcement_correction_restatement_history.py": ["--max-pages", "1", "--page-size", "1"],
        "scripts/collect_security_lifecycle_control_events_cninfo.py": ["--max-pages", "1", "--page-size", "1"],
        "scripts/collect_historical_suspension_resumption.py": ["--max-tasks", "1"],
        "scripts/collect_pledge_reduction_unlocks_history.py": ["--max-pages-per-feed", "1"],
        "scripts/collect_institutional_fund_holdings_history.py": ["--max-tasks", "1"],
        "scripts/collect_policy_news_original_source_archive.py": ["--max-articles", "3"],
    }
    if task.get("bounded"):
        command += bounded_args.get(task["entrypoint"], [])
    return command


def manifest_snapshot(formal_root: Path) -> dict[str, str]:
    if not formal_root.exists():
        return {}
    return {
        str(path.relative_to(formal_root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in formal_root.rglob("manifest.json")
        if path.is_file()
    }


def formal_package_result(task: dict, formal_root: Path, previous_manifests: dict[str, str] | None = None) -> dict:
    direct = formal_root / task["dataset_id"] / "manifest.json"
    candidates = [direct] if direct.is_file() else []
    if formal_root.exists():
        for candidate in formal_root.rglob("manifest.json"):
            if candidate == direct or candidate.parent.name != task["dataset_id"]:
                continue
            try:
                payload = json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if (isinstance(payload, dict)
                    and payload.get("schema") == "longxing.collector-contract.v2"
                    and payload.get("dataset_id") == task["dataset_id"]):
                candidates.append(candidate)
    if len(candidates) != 1:
        return {
            "status": "BLOCKED" if candidates else "MISSING",
            "manifest": None,
            "errors": ["multiple formal packages found"] if candidates else ["formal CONTRACT-v2 manifest missing"],
        }
    manifest_key = str(candidates[0].relative_to(formal_root))
    manifest_hash = hashlib.sha256(candidates[0].read_bytes()).hexdigest()
    if previous_manifests is not None and previous_manifests.get(manifest_key) == manifest_hash:
        return {
            "status": "MISSING",
            "manifest": str(candidates[0]),
            "errors": ["formal CONTRACT-v2 manifest was not updated by this execution"],
        }
    result = validate(candidates[0], verify_github_runs=False, contract_version="v2")
    declared_id = result.get("dataset_id")
    declared_tier = result.get("acceptance_tier")
    if declared_id != task["dataset_id"] or declared_tier != task["acceptance_tier"]:
        return {
            "status": "BLOCKED",
            "manifest": str(candidates[0]),
            "errors": [f"formal package identity mismatch: {declared_id!r}/{declared_tier!r}"],
        }
    return {
        "status": result.get("collection_status", "BLOCKED"),
        "pit_status": result.get("pit_status"),
        "manifest": str(candidates[0]),
        "errors": result.get("errors", []),
        "collection_errors": result.get("collection_errors", []),
    }


def execute_task(task: dict, formal_root: Path, retries: int, timeout: int, delay: float) -> dict:
    checkpoint = load_checkpoint(task)
    prior_package = formal_package_result(task, formal_root) if task.get("resume") and checkpoint.get("status") == "PASS" else None
    if prior_package and prior_package["status"] == "PASS":
        task.update(status="PASS", resumed=True, formal_package=prior_package)
        return task
    previous_manifests = manifest_snapshot(formal_root)
    task["_manifest_snapshot_before_execution"] = previous_manifests
    task["status"] = "RUNNING"
    checkpoint.update({
        "dataset_id": task["dataset_id"],
        "entrypoint": task["entrypoint"],
        "status": "RUNNING",
        "started_at": now(),
        "time_window": {"start": task["start"], "end": task["end"]},
        "bounded": task.get("bounded", False),
        "input_evidence": task.get("input_evidence", {}),
    })
    save_checkpoint(task, checkpoint)
    try:
        command = build_command(task, formal_root)
    except FileNotFoundError as exc:
        task["status"], task["reason"] = "BLOCKED", str(exc)
        save_checkpoint(task, {**checkpoint, "status": "BLOCKED", "reason": task["reason"]})
        return task
    if command is None:
        task["status"], task["reason"] = "BLOCKED", "BLOCKED_INPUT_MISSING: parameter adapter unavailable"
        save_checkpoint(task, {**checkpoint, "status": "BLOCKED", "reason": task["reason"]})
        return task
    log = Path(task["paths"]["logs"]) / "collector.log"
    last_error = ""
    for attempt in range(1, retries + 1):
        try:
            result = subprocess.run(command, text=True, capture_output=True, timeout=timeout)
            append_text(log, json.dumps({
                "attempt": attempt,
                "command": command,
                "returncode": result.returncode,
                "stdout": result.stdout,
                "stderr": result.stderr,
            }, ensure_ascii=False) + "\n")
            if result.returncode == 0:
                package = formal_package_result(task, formal_root, previous_manifests)
                task["formal_package"] = package
                if package["status"] in ("PASS", "PARTIAL", "BLOCKED"):
                    task["status"] = package["status"]
                else:
                    output_files = [path for path in Path(task["paths"]["raw"]).rglob("*") if path.is_file() and path.stat().st_size]
                    task["status"] = "PARTIAL" if output_files else "EMPTY"
                    task["reason"] = "; ".join(package["errors"]) + (
                        "; non-empty collector output exists" if output_files
                        else "; no formal package or verifiable output; EMPTY is unverified and cannot pass acceptance"
                    )
                if task["status"] != "PASS":
                    if not task.get("reason"):
                        task["reason"] = "; ".join(package["errors"])
                save_checkpoint(task, {
                    **checkpoint,
                    "status": task["status"],
                    "attempts": attempt,
                    "completed_at": now(),
                    "command": command,
                    "formal_package": package,
                })
                return task
            last_error = f"exit={result.returncode}; {result.stderr[-500:]}"
        except subprocess.TimeoutExpired as exc:
            last_error = f"timeout={timeout}; {type(exc).__name__}"
            stdout = exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
            stderr = exc.stderr.decode(errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            append_text(log, json.dumps({
                "attempt": attempt,
                "command": command,
                "error": last_error,
                "stdout": stdout,
                "stderr": stderr,
            }, ensure_ascii=False) + "\n")
        if attempt == retries:
            package = formal_package_result(task, formal_root, previous_manifests)
            if package["status"] == "PARTIAL":
                task.update(status="PARTIAL", reason=last_error, formal_package=package)
                save_checkpoint(task, {
                    **checkpoint, "status": "PARTIAL", "attempts": attempt,
                    "last_error": last_error, "formal_package": package, "command": command,
                })
                return task
            if package["status"] == "BLOCKED":
                details = "; ".join(package["errors"])
                task.update(status="BLOCKED", reason=f"{last_error}; {details}".strip("; "), formal_package=package)
                save_checkpoint(task, {
                    **checkpoint, "status": "BLOCKED", "attempts": attempt,
                    "last_error": last_error, "formal_package": package, "command": command,
                })
                return task
        save_checkpoint(task, {
            **checkpoint,
            "status": "FAILED",
            "attempts": attempt,
            "last_error": last_error,
            "command": command,
        })
        if attempt < retries:
            time.sleep(delay)
    task["status"], task["reason"] = "FAILED", last_error
    save_checkpoint(task, {
        **checkpoint,
        "status": "FAILED",
        "attempts": retries,
        "last_error": last_error,
        "command": command,
    })
    return task


def run_plan(plan: dict, formal_root: Path, execute: bool, workers: int, retries: int, timeout: int, delay: float) -> dict:
    if execute:
        grouped: dict[str, list[dict]] = {}
        for task in plan["tasks"]:
            if task["status"] not in ("PASS", "BLOCKED"):
                grouped.setdefault(task["entrypoint"], []).append(task)
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futures = {
                pool.submit(execute_task, tasks[0], formal_root, retries, timeout, delay): tasks
                for tasks in grouped.values()
            }
            for future in as_completed(futures):
                representative = future.result()
                previous_manifests = representative.pop("_manifest_snapshot_before_execution", {})
                for task in futures[future]:
                    if task is representative:
                        continue
                    package = formal_package_result(task, formal_root, previous_manifests)
                    task["formal_package"] = package
                    if package["status"] in ("PASS", "PARTIAL", "BLOCKED"):
                        task["status"] = package["status"]
                        if task["status"] != "PASS":
                            task["reason"] = "; ".join(package["errors"])
                    elif representative["status"] in ("FAILED", "BLOCKED", "EMPTY"):
                        task["status"] = representative["status"]
                        task["reason"] = representative.get("reason")
                    else:
                        task["status"] = "PARTIAL"
                        task["reason"] = "; ".join(package["errors"])
                    save_checkpoint(task, {
                        **load_checkpoint(task),
                        "status": task["status"],
                        "formal_package": package,
                        "collector_entrypoint": task["entrypoint"],
                    })
    plan["counts"] = {state: sum(task["status"] == state for task in plan["tasks"]) for state in STATES}
    plan["completed_at"] = now()
    return plan


def write_reports(plan: dict, output: Path) -> None:
    output.mkdir(parents=True, exist_ok=True)
    (output / "33-domain-unified-task-plan.json").write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    lines = ["# 33域统一采集任务计划", "", f"- 注册域：{plan['registered_domains']}", f"- 去重采集入口：{plan['collector_entries']}"]
    lines += [f"| {t['dataset_id']} | {t['entrypoint']} | {t['status']} | {t.get('reason', '—')} |" for t in plan["tasks"]]
    (output / "33-domain-unified-task-plan.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--shards", type=int, default=20)
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/collectors"))
    parser.add_argument("--plan-dir", type=Path, default=Path("reports/33-domain-task-plan"))
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--domains", help="comma-separated registered dataset IDs")
    parser.add_argument("--group", choices=("T1_CORE_FACTS", "T2_CORPORATE_CONTEXT", "T3_MARKET_AUXILIARY"))
    parser.add_argument("--inputs-json", type=Path, help="JSON mapping dataset IDs to input path descriptors (path/source/source_url/sha256)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--delay", type=float, default=1.0)
    args = parser.parse_args()
    if args.execute and args.dry_run:
        parser.error("--execute and --dry-run cannot be used together")
    if args.execute:
        if not args.bounded or not args.start or not args.end:
            parser.error("--execute requires --bounded and explicit --start/--end; full-range execution is intentionally disabled")
        try:
            window_start = date.fromisoformat(args.start)
            window_end = date.fromisoformat(args.end)
        except ValueError:
            parser.error("--start and --end must be ISO dates (YYYY-MM-DD)")
        if window_start > window_end or (window_end - window_start).days > 7:
            parser.error("bounded execution permits an inclusive date window no longer than 8 calendar days")
    elif args.resume:
        parser.error("--resume requires --execute")
    if args.shards < 1 or args.workers < 1 or args.retries < 1 or args.timeout < 1 or args.delay < 0:
        parser.error("shards/workers/retries/timeout must be positive and delay non-negative")
    inputs = {}
    if args.inputs_json:
        try:
            inputs = json.loads(args.inputs_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            parser.error(f"cannot read --inputs-json: {exc}")
        if not isinstance(inputs, dict):
            parser.error("--inputs-json must contain an object keyed by dataset ID")
    start = args.start or "1990-01-01"
    end = args.end or date.today().isoformat()
    requested_domains = {value.strip() for value in args.domains.split(",") if value.strip()} if args.domains else None
    registered_ids = {item["dataset_id"] for item in load_registry()["items"]}
    if args.domains and not requested_domains:
        parser.error("--domains must contain at least one registered dataset ID")
    if requested_domains and not requested_domains <= registered_ids:
        parser.error(f"unregistered domain IDs: {sorted(requested_domains - registered_ids)}")
    if set(inputs) - registered_ids:
        parser.error(f"--inputs-json contains unregistered domains: {sorted(set(inputs) - registered_ids)}")
    plan = create_plan(
        args.output_dir, load_registry(), start, end, args.shards, args.bounded,
        inputs=inputs, domain_ids=requested_domains, acceptance_tier=args.group,
        resume=args.resume,
    )
    if not plan["tasks"]:
        parser.error("the selected domain/group set is empty")
    plan = run_plan(plan, args.output_dir, args.execute, args.workers, args.retries, args.timeout, args.delay)
    write_reports(plan, args.plan_dir)
    print(json.dumps(plan, ensure_ascii=False, indent=2))
    if args.execute:
        return 0 if plan["counts"]["PASS"] == plan["registered_domains"] else 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
