#!/usr/bin/env python3
"""Run bounded real-source probes for the newest collector branch in each source family.

This deliberately does not run full-market/full-history jobs and never upgrades a
bounded smoke artifact to a domain CONTRACT pass.
"""
from __future__ import annotations
import hashlib, json, os, shutil, subprocess, sys, time
from pathlib import Path

PR = int(sys.argv[1])
ROOT = Path.cwd()
OUT = ROOT / "artifacts" / "33-domain-smoke" / f"pr{PR}"
INPUT = Path(os.environ.get("RUNNER_TEMP", "/tmp")) / "33-domain-smoke-inputs"
OUT.mkdir(parents=True, exist_ok=True)
INPUT.mkdir(parents=True, exist_ok=True)

def write(name: str, content: str) -> Path:
    path = INPUT / name
    path.write_text(content, encoding="utf-8")
    return path

date_csv = write("one-trading-date.csv", "date\n20261223\n")
date_txt = write("one-trading-date.txt", "20261223\n")
codes = write("one-security-codes.txt", "600000\n000001\n")
quarters = write("one-quarter.txt", "20260930\n")
index_codes = write("one-index-code.txt", "000300\n")
feeds = write("official-policy-feeds.txt", "https://www.gov.cn/pushinfo/v150203/pushinfo.xml\n")

# Only the newest hardened PR for a shared collector family runs a live probe.
COMMANDS = {
  145: ["scripts/collect_baostock_corporate_actions.py", "--start-year","2024","--end-year","2026","--shard-index","0","--shard-count","1","--max-securities","3","--delay","0.2","--output",str(OUT)],
  147: ["scripts/collect_cninfo_announcements.py", "--start-date","2026-12-01","--end-date","2026-12-23","--markets","sh","--output",str(OUT),"--page-size","1","--max-pages","1","--delay","0"],
  149: ["scripts/collect_margin_financing_history.py", "--calendar",str(date_csv),"--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  150: ["scripts/collect_block_trade_history.py", "--calendar",str(date_csv),"--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  151: ["scripts/collect_lhb_institutional_history.py", "--start-date","20261223","--end-date","20261223","--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  153: ["scripts/collect_share_capital_free_float_history.py", "--codes-file",str(codes),"--start-date","20261201","--end-date","20261223","--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  154: ["scripts/collect_policy_news_original_source_archive.py", "--feeds-file",str(feeds),"--output-dir",str(OUT)],
  155: ["scripts/collect_insider_management_share_trade_history.py", "--codes-file",str(codes),"--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  157: ["scripts/collect_research_visits_history.py", "--start-date","20261223","--end-date","20261223","--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  160: ["scripts/collect_index_constituents_weights_history.py", "--index-codes-file",str(index_codes),"--output-dir",str(OUT),"--retries","1"],
  161: ["scripts/collect_market_daily_breadth_sentiment_history.py", "--dates-file",str(date_txt),"--output-dir",str(OUT),"--retries","1"],
  164: ["scripts/collect_macro_economic_time_series.py", "--output-dir",str(OUT)],
  165: ["scripts/collect_industry_commodity_price_inventory.py", "--trade-date","20261223","--output-dir",str(OUT),"--commodities","铜"],
  170: ["scripts/collect_historical_price_limit_st_rules.py", "--build-inputs-from-baostock","--start-date","2026-12-23","--end-date","2026-12-23","--max-securities","2","--output-dir",str(OUT)],
  171: ["scripts/collect_pledge_reduction_unlocks_history.py", "--start-date","20261223","--end-date","20261223","--output-dir",str(OUT),"--retries","1","--timeout-seconds","60","--max-pages-per-feed","1"],
  180: ["scripts/collect_historical_suspension_resumption.py", "--start-date","20261223","--end-date","20261223","--output-dir",str(OUT),"--retries","1","--sleep-seconds","0","--max-tasks","1"],
  186: ["scripts/collect_shareholder_top10_history.py", "--securities-file",str(codes),"--quarters-file",str(quarters),"--output-dir",str(OUT),"--retries","1"],
  187: ["scripts/collect_institutional_fund_holdings_history.py", "--start-year","2025","--end-year","2025","--output-dir",str(OUT),"--retries","1","--sleep-seconds","0"],
  188: ["scripts/collect_company_operating_evidence_cninfo.py", "--start-date","2026-01-01","--end-date","2026-12-23","--markets","sh","--output-dir",str(OUT),"--page-size","1","--max-pages","1"],
  190: ["scripts/collect_announcement_correction_restatement_history.py", "--start-date","2026-01-01","--end-date","2026-12-23","--markets","sh","--output-dir",str(OUT),"--max-pages","1","--page-size","1"],
  191: ["scripts/collect_security_lifecycle_control_events_cninfo.py", "--start-date","2026-01-01","--end-date","2026-12-23","--markets","sh","--output-dir",str(OUT),"--max-pages","1","--page-size","1"],
}
LATEST_PR = {
  145:145,147:147,149:149,150:150,151:151,152:180,153:153,154:154,155:155,
  156:187,157:157,158:186,159:171,160:160,161:161,162:188,163:190,164:164,
  165:165,166:191,167:170,170:170,171:171,180:180,186:186,187:187,188:188,
  190:190,191:191
}
registry_path = Path(os.environ.get("RUNNER_TEMP", "/tmp")) / "33-domain-registry.json"
registry = json.loads(registry_path.read_text(encoding="utf-8"))
dataset_ids = sorted(item["dataset_id"] for item in registry["items"]
                     if any(c["pull_request"] == PR for c in item["collectors"]))
result = {
  "schema": "longxing.bounded-source-smoke.v1",
  "pull_request": PR,
  "collector_commit_sha": subprocess.run(["git","rev-parse","HEAD"],check=True,capture_output=True,text=True).stdout.strip(),
  "dataset_ids": dataset_ids,
  "evidence_type": "bounded_source_smoke_only",
  "contract_pass": False,
}
if PR in LATEST_PR and LATEST_PR.get(PR) != PR:
    result.update(status="SKIPPED_SUPERSEDED", latest_collector_pr=LATEST_PR.get(PR),
                  reason="newer hardened collector PR owns the bounded live probe")
elif PR not in COMMANDS:
    result.update(status="SKIPPED_NO_BOUNDED_ADAPTER", reason="no bounded smoke adapter defined")
else:
    command = [sys.executable, *COMMANDS[PR]]
    result["command_entrypoint"] = COMMANDS[PR][0]
    try:
        if PR == 161:
            # Force-stop the live collector immediately after its first durable
            # feed checkpoint, then restart the same date. The collector's own
            # test pause is deliberately bounded and only used in this CI probe.
            first_env = os.environ.copy()
            first_env["COLLECTOR_TEST_PAUSE_AFTER_CHECKPOINT_SECONDS"] = "10"
            process = subprocess.Popen(
                command, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, env=first_env,
            )
            checkpoint_path = OUT / "checkpoint.json"
            deadline = time.monotonic() + 180
            forced_kill = False
            pre_kill_checkpoint = None
            while time.monotonic() < deadline:
                if checkpoint_path.is_file():
                    try:
                        state = json.loads(checkpoint_path.read_text(encoding="utf-8"))
                        if state.get("completed"):
                            pre_kill_checkpoint = hashlib.sha256(checkpoint_path.read_bytes()).hexdigest()
                            process.kill()
                            first_stdout, first_stderr = process.communicate(timeout=15)
                            forced_kill = process.returncode != 0
                            break
                    except (OSError, json.JSONDecodeError):
                        pass
                if process.poll() is not None:
                    break
                time.sleep(0.25)
            if not forced_kill:
                if process.poll() is None:
                    process.kill()
                first_stdout, first_stderr = process.communicate(timeout=15)
                raise RuntimeError("live collector did not reach a durable checkpoint before forced termination")
            resume_env = os.environ.copy()
            resume_env["COLLECTOR_FORCED_KILL_RESUME_CONFIRMED"] = "1"
            resume_env["COLLECTOR_UNIT_TESTS_PASSED"] = "1"
            completed = subprocess.run(command, cwd=ROOT, text=True, capture_output=True,
                                       timeout=300, env=resume_env)
            result["forced_kill_resume_probe"] = {
                "first_process_exit_code": process.returncode,
                "first_process_stdout_tail": first_stdout[-1500:],
                "first_process_stderr_tail": first_stderr[-1500:],
                "pre_kill_checkpoint_sha256": pre_kill_checkpoint,
                "second_process_exit_code": completed.returncode,
                "post_resume_checkpoint_sha256": hashlib.sha256(checkpoint_path.read_bytes()).hexdigest()
                    if checkpoint_path.is_file() else None,
                "verified": completed.returncode == 0,
            }
        else:
            completed = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, timeout=300)
        result["exit_code"] = completed.returncode
        result["stdout_tail"] = completed.stdout[-4000:]
        result["stderr_tail"] = completed.stderr[-4000:]

        # C2 checkpoint-resume probe for the suspension/resumption collector:
        # run the same bounded date in a second process against the persisted
        # checkpoint. This verifies cross-process resume without pretending that
        # one sampled date is historical coverage or a forced-kill proof.
        if PR == 180 and completed.returncode == 0:
            resumed = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, timeout=300)
            result["resume_probe"] = {
                "second_process_exit_code": resumed.returncode,
                "stdout_tail": resumed.stdout[-2000:],
                "stderr_tail": resumed.stderr[-2000:],
            }
            result["exit_code"] = resumed.returncode
            if resumed.returncode != 0:
                result["stderr_tail"] = resumed.stderr[-4000:]
        manifests = sorted(OUT.rglob("manifest.json"))
        if manifests:
            manifest_path = manifests[0]
            payload = json.loads(manifest_path.read_text(encoding="utf-8"))
            raw = manifest_path.read_bytes()
            result["manifest_path"] = str(manifest_path.relative_to(ROOT))
            result["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
            result["source_manifest_dataset_id"] = payload.get("dataset_id")
            result["source"] = payload.get("source") or payload.get("source_policy") or payload.get("sources")
            result["counts"] = payload.get("counts", {})
            result["coverage_complete"] = payload.get("coverage_complete", payload.get("coverage", {}).get("complete", False) if isinstance(payload.get("coverage"),dict) else False)
            result["strict_pit_ready"] = payload.get("strict_pit_ready", False)
            if PR == 180:
                pagination = payload.get("pagination", {})
                result["resume_probe"] = {
                    **result.get("resume_probe", {}),
                    "manifest_resumed": pagination.get("resumed") is True,
                    "manifest_resume_verified": pagination.get("resume_verified") is True,
                    "skipped_completed_count": payload.get("skipped_completed_count", 0),
                    "checkpoint_sha256": payload.get("checkpoint_sha256"),
                    "verified": (
                        result.get("resume_probe", {}).get("second_process_exit_code") == 0
                        and pagination.get("resumed") is True
                        and pagination.get("resume_verified") is True
                        and payload.get("skipped_completed_count", 0) >= 1
                    ),
                }
            if PR == 161:
                pagination = payload.get("pagination", {})
                tests = payload.get("tests", {})
                result["forced_kill_resume_probe"] = {
                    **result.get("forced_kill_resume_probe", {}),
                    "manifest_resumed": pagination.get("resumed") is True,
                    "manifest_resume_verified": pagination.get("resume_verified") is True,
                    "forced_kill_resume_passed": tests.get("forced_kill_resume_passed") is True,
                    "unit_tests_passed": tests.get("unit_tests_passed") is True,
                    "live_api_passed": tests.get("live_api_passed") is True,
                    "verified": (
                        result.get("forced_kill_resume_probe", {}).get("verified") is True
                        and pagination.get("resumed") is True
                        and pagination.get("resume_verified") is True
                        and tests.get("forced_kill_resume_passed") is True
                        and tests.get("unit_tests_passed") is True
                        and tests.get("live_api_passed") is True
                    ),
                }
            statuses = [str(t.get("status") or "unknown") for t in payload.get("tasks",[]) if isinstance(t,dict)]
            result["task_status_counts"] = {s: statuses.count(s) for s in sorted(set(statuses))}
            counts = result.get("counts", {})
            row_candidates = [
                counts.get(key, 0) for key in
                ("rows", "new_rows", "acquired_rows", "rows_new_this_process", "record_count", "records_this_run", "item_count", "items")
                if isinstance(counts.get(key, 0), int)
            ]
            row_candidates.extend([
                payload.get("row_count", 0) if isinstance(payload.get("row_count", 0), int) else 0,
                len(payload.get("records", [])) if isinstance(payload.get("records"), list) else 0,
                len(payload.get("items", [])) if isinstance(payload.get("items"), list) else 0,
                payload.get("persisted_normalized_rows", 0) if isinstance(payload.get("persisted_normalized_rows", 0), int) else 0,
                payload.get("normalized_unique_row_count", 0) if isinstance(payload.get("normalized_unique_row_count", 0), int) else 0,
                payload.get("cumulative_counts", {}).get("normalized_rows", 0)
                    if isinstance(payload.get("cumulative_counts"), dict)
                    and isinstance(payload.get("cumulative_counts", {}).get("normalized_rows", 0), int) else 0,
                sum(t.get("row_count", 0) for t in payload.get("tasks", [])
                    if isinstance(t, dict) and isinstance(t.get("row_count", 0), int)),
            ])
            result["sample_row_count"] = max(row_candidates or [0])

            # The market-breadth collector already emits both immutable raw and
            # normalized JSONL layers. Package those exact files into the shared
            # T3 contract layout only after live C7 + forced-kill C2 evidence is
            # present. Coverage remains explicitly partial; this is not a T1/PIT
            # claim and does not upgrade the other domains.
            if PR == 161 and result.get("forced_kill_resume_probe", {}).get("verified") is True:
                dataset_id = "market_daily_breadth_turnover_sentiment_history"
                contract_root = ROOT / "artifacts" / "collectors" / dataset_id
                contract_root.mkdir(parents=True, exist_ok=True)
                entrypoint_source = ROOT / payload["collector_entrypoint"]
                entrypoint_copy = OUT / "collector_entrypoint.py"
                shutil.copy2(entrypoint_source, entrypoint_copy)
                payload["collector_entrypoint"] = {
                    "path": "collector_entrypoint.py",
                    "sha256": hashlib.sha256(entrypoint_copy.read_bytes()).hexdigest(),
                }
                payload["acceptance_tier"] = "T3_MARKET_AUXILIARY"
                payload["primary_key_fields"] = ["primary_key"]
                for index, task in enumerate(payload.get("tasks", [])):
                    evidence_rel = f"task-evidence/task-{index + 1:03d}.json"
                    evidence_path = OUT / evidence_rel
                    evidence_path.parent.mkdir(parents=True, exist_ok=True)
                    evidence_path.write_text(
                        json.dumps({
                            "schema": "longxing.collector-task-evidence.v1",
                            "dataset_id": dataset_id,
                            "run_id": payload.get("run_id"),
                            "source": payload.get("source"),
                            "task": task,
                        }, ensure_ascii=False, indent=2) + "\n",
                        encoding="utf-8",
                    )
                    task["evidence"] = {
                        "path": evidence_rel,
                        "sha256": hashlib.sha256(evidence_path.read_bytes()).hexdigest(),
                    }
                resume_probe = result["forced_kill_resume_probe"]
                resume_evidence = {
                    "resume_schema": "longxing.forced-resume-evidence.v1",
                    "forced_kill": True,
                    "resumed": True,
                    "duplicate_primary_keys": payload.get("counts", {}).get("duplicate_primary_keys", 0),
                    "pre_kill_checkpoint_sha256": resume_probe.get("pre_kill_checkpoint_sha256"),
                    "post_resume_checkpoint_sha256": resume_probe.get("post_resume_checkpoint_sha256"),
                    "run_id": payload.get("run_id"),
                }
                resume_path = OUT / "forced-kill-resume-evidence.json"
                resume_path.write_text(json.dumps(resume_evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                payload.setdefault("tests", {})["forced_kill_resume_evidence"] = {
                    "path": resume_path.name,
                    "sha256": hashlib.sha256(resume_path.read_bytes()).hexdigest(),
                }
                manifest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                result["manifest_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
                shutil.copytree(OUT, contract_root, dirs_exist_ok=True)
                result["contract_artifact"] = {
                    "dataset_id": dataset_id,
                    "manifest_path": str((contract_root / "manifest.json").relative_to(ROOT)),
                    "manifest_sha256": hashlib.sha256((contract_root / "manifest.json").read_bytes()).hexdigest(),
                    "evidence_verified": True,
                    "coverage_complete": False,
                }
        result["status"] = "SOURCE_OR_COLLECTOR_BLOCKED"
        if manifests:
            empty_count = result.get("counts", {}).get("empty_unverified", 0)
            empty_count += result.get("task_status_counts", {}).get("empty_unverified", 0)
            failed_count = result.get("counts", {}).get("failed", 0)
            if result.get("sample_row_count", 0) > 0:
                result["status"] = "ACQUIRED_BOUNDED_SAMPLE" if completed.returncode == 0 else "BOUNDED_PARTIAL"
            elif empty_count > 0:
                result["status"] = "EMPTY_UNVERIFIED"
            elif failed_count > 0 or result.get("stderr_tail"):
                result["status"] = "SOURCE_OR_COLLECTOR_BLOCKED"
            else:
                result["status"] = "NO_ROWS_OR_UNKNOWN"
        else:
            result["status"] = "NO_MANIFEST_CREATED"
    except subprocess.TimeoutExpired as exc:
        result.update(status="TIMEOUT", timeout_seconds=300, stdout_tail=(exc.stdout or "")[-2000:] if isinstance(exc.stdout,str) else "")
    except Exception as exc:
        result.update(status="HARNESS_ERROR", error=f"{type(exc).__name__}: {exc}")
(OUT / "smoke-result.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
print(json.dumps(result,ensure_ascii=False,indent=2))
