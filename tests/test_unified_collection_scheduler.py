import json
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

from scripts import unified_collection_scheduler as scheduler


def test_registry_has_33_domains_and_21_adapter_entrypoints(tmp_path):
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    plan = scheduler.create_plan(tmp_path / "artifacts", registry, "2026-12-22", "2026-12-23", 20, True)
    assert plan["registered_domains"] == 33
    assert plan["collector_entries"] == 21
    assert set(plan["selected_entrypoints"]) == set(scheduler.ADAPTERS)
    assert len({task["paths"]["root"] for task in plan["tasks"]}) == 33
    entrypoints = {collector["entrypoint"] for item in registry["items"] for collector in item["collectors"]}
    assert entrypoints == set(scheduler.ADAPTERS)
    macro = next(task for task in plan["tasks"] if task["dataset_id"] == "macro_industry_market_time_series")
    assert macro["entrypoint"] == "scripts/collect_macro_economic_time_series.py"


def test_filtered_plan_counts_only_selected_collector_entrypoints(tmp_path):
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    plan = scheduler.create_plan(
        tmp_path / "artifacts",
        registry,
        "2026-12-22",
        "2026-12-23",
        20,
        True,
        domain_ids={"macro_industry_market_time_series"},
    )
    assert plan["registered_domains"] == 1
    assert plan["registry_domains"] == 33
    assert plan["collector_entries"] == 1
    assert plan["selected_entrypoints"] == ["scripts/collect_macro_economic_time_series.py"]


def test_every_adapter_flag_exists_in_its_collector_cli(tmp_path):
    for entrypoint in sorted(scheduler.ADAPTERS):
        inputs = {}
        for name in scheduler.required_input_names(entrypoint):
            path = tmp_path / f"{Path(entrypoint).stem}-{name}.txt"
            contents = {
                "calendar": "date\n2026-12-22\n",
                "dates": "20261222\n",
                "codes": "600000\n",
                "securities": "sh600000\n",
                "quarters": "20260930\n",
                "indexes": "000300\n",
                "feeds": "https://www.gov.cn/zhengce/zuixin/ZUIXINZHENGCE.json\n",
            }[name]
            path.write_text(contents, encoding="utf-8")
            inputs[name] = str(path)
        task = {
            "dataset_id": "adapter-contract-test",
            "entrypoint": entrypoint,
            "start": "2026-12-22",
            "end": "2026-12-23",
            "bounded": True,
            "input_files": inputs,
            "paths": {"raw": str(tmp_path / "raw"), "root": str(tmp_path)},
        }
        command = scheduler.build_command(task, tmp_path / "formal")
        help_result = subprocess.run(
            [sys.executable, entrypoint, "--help"],
            text=True,
            capture_output=True,
            check=True,
        )
        available_flags = set(re.findall(r"--[a-z][a-z0-9-]*", help_result.stdout + help_result.stderr))
        command_flags = {argument for argument in command if argument.startswith("--")}
        assert command_flags <= available_flags, f"{entrypoint} has unsupported flags: {command_flags - available_flags}"


def test_missing_input_file_blocks_without_creating_fixture_values(tmp_path):
    task = {
        "dataset_id": "calendar-domain",
        "entrypoint": "scripts/collect_margin_financing_history.py",
        "input_files": {},
        "paths": {
            "root": str(tmp_path),
            "raw": str(tmp_path / "raw"),
            "normalized": str(tmp_path / "normalized"),
            "manifest": str(tmp_path / "manifest"),
            "logs": str(tmp_path / "logs"),
            "checkpoint": str(tmp_path / "checkpoint.json"),
        },
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
    }
    result = scheduler.execute_task(task, tmp_path, retries=1, timeout=1, delay=0)
    assert result["status"] == "BLOCKED"
    assert "BLOCKED_INPUT_MISSING" in result["reason"]
    assert not (tmp_path / "inputs").exists()


def test_input_file_hash_and_declared_source_are_checkpointable(tmp_path):
    path = tmp_path / "codes.txt"
    path.write_text("600000\n", encoding="utf-8")
    task = {
        "entrypoint": "scripts/collect_insider_management_share_trade_history.py",
        "input_files": {
            "codes": {
                "path": str(path),
                "source": "operator-supplied",
                "sha256": scheduler.file_sha256(path),
            },
        },
    }
    evidence = scheduler.describe_inputs(task)
    assert evidence["codes"]["sha256"] == scheduler.file_sha256(path)
    assert evidence["codes"]["source"] == "operator-supplied"


def test_declared_input_hash_mismatch_is_rejected(tmp_path):
    path = tmp_path / "calendar.csv"
    path.write_text("date\n20261222\n", encoding="utf-8")
    task = {
        "entrypoint": "scripts/collect_margin_financing_history.py",
        "input_files": {"calendar": {"path": str(path), "sha256": "0" * 64}},
    }
    try:
        scheduler.describe_inputs(task)
    except ValueError as exc:
        assert "SHA-256 mismatch" in str(exc)
    else:
        raise AssertionError("input with a mismatched declared hash was accepted")


def test_bounded_date_inputs_must_stay_inside_requested_window(tmp_path):
    path = tmp_path / "dates.txt"
    path.write_text("20261224\n", encoding="utf-8")
    task = {"start": "2026-12-22", "end": "2026-12-23"}
    try:
        scheduler.validate_bounded_input(task, "dates", path)
    except ValueError as exc:
        assert "outside the requested window" in str(exc)
    else:
        raise AssertionError("out-of-window dates were accepted")


def test_bounded_security_and_feed_lists_are_capped(tmp_path):
    path = tmp_path / "codes.txt"
    path.write_text("600000\n000001\n300001\n", encoding="utf-8")
    try:
        scheduler.validate_bounded_input(
            {"start": "2026-12-22", "end": "2026-12-23"},
            "codes",
            path,
        )
    except ValueError as exc:
        assert "maximum is 2" in str(exc)
    else:
        raise AssertionError("oversized bounded security list was accepted")


def test_collector_exit_zero_without_formal_manifest_is_never_pass(tmp_path, monkeypatch):
    task = {
        "dataset_id": "research_visits_history",
        "acceptance_tier": "T2_CORPORATE_CONTEXT",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "input_files": {},
        "paths": {
            "root": str(tmp_path / "domain"),
            "raw": str(tmp_path / "domain" / "raw"),
            "normalized": str(tmp_path / "domain" / "normalized"),
            "manifest": str(tmp_path / "domain" / "manifest"),
            "logs": str(tmp_path / "domain" / "logs"),
            "checkpoint": str(tmp_path / "domain" / "checkpoint.json"),
        },
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "resume": False,
    }
    Path(task["paths"]["raw"]).mkdir(parents=True)
    monkeypatch.setattr(
        scheduler.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout="finished", stderr=""),
    )
    result = scheduler.execute_task(task, tmp_path, retries=1, timeout=1, delay=0)
    assert result["status"] == "EMPTY"
    assert "formal CONTRACT-v2 manifest missing" in result["reason"]
    checkpoint = json.loads(Path(task["paths"]["checkpoint"]).read_text())
    assert checkpoint["status"] == "EMPTY"


def test_collector_cannot_reuse_a_stale_formal_package_as_pass(tmp_path, monkeypatch):
    task = {
        "dataset_id": "research_visits_history",
        "acceptance_tier": "T2_CORPORATE_CONTEXT",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "input_files": {},
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "resume": False,
        "paths": {
            "root": str(tmp_path / "domain"),
            "raw": str(tmp_path / "domain" / "raw"),
            "normalized": str(tmp_path / "domain" / "normalized"),
            "manifest": str(tmp_path / "domain" / "manifest"),
            "logs": str(tmp_path / "domain" / "logs"),
            "checkpoint": str(tmp_path / "domain" / "checkpoint.json"),
        },
    }
    formal_root = tmp_path / "formal"
    manifest = formal_root / task["dataset_id"] / "manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({
        "schema": "longxing.collector-contract.v2",
        "dataset_id": task["dataset_id"],
    }))
    Path(task["paths"]["raw"]).mkdir(parents=True)
    monkeypatch.setattr(
        scheduler,
        "validate",
        lambda *args, **kwargs: {
            "dataset_id": task["dataset_id"],
            "acceptance_tier": task["acceptance_tier"],
            "collection_status": "PASS",
            "pit_status": "STRICT_READY",
            "collection_errors": [],
        },
    )
    monkeypatch.setattr(
        scheduler.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout="", stderr=""),
    )
    result = scheduler.execute_task(task, formal_root, retries=1, timeout=1, delay=0)
    assert result["status"] == "EMPTY"
    assert "was not updated by this execution" in result["reason"]


def test_nonzero_collector_exit_keeps_formal_validation_errors(tmp_path, monkeypatch):
    task = {
        "dataset_id": "research_visits_history",
        "acceptance_tier": "T2_CORPORATE_CONTEXT",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "input_files": {},
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "resume": False,
        "paths": {
            "root": str(tmp_path / "domain"),
            "raw": str(tmp_path / "domain" / "raw"),
            "normalized": str(tmp_path / "domain" / "normalized"),
            "manifest": str(tmp_path / "domain" / "manifest"),
            "logs": str(tmp_path / "domain" / "logs"),
            "checkpoint": str(tmp_path / "domain" / "checkpoint.json"),
        },
    }
    formal_root = tmp_path / "formal"
    manifest = formal_root / task["dataset_id"] / "manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({
        "schema": "longxing.collector-contract.v2",
        "dataset_id": task["dataset_id"],
    }))
    Path(task["paths"]["raw"]).mkdir(parents=True)
    monkeypatch.setattr(
        scheduler,
        "validate",
        lambda *args, **kwargs: {
            "dataset_id": task["dataset_id"],
            "acceptance_tier": task["acceptance_tier"],
            "collection_status": "BLOCKED",
            "pit_status": "NOT_READY",
            "collection_errors": ["source request failed"],
            "errors": ["source request failed", "normalized file missing"],
        },
    )
    def fail_after_writing_manifest(*args, **kwargs):
        manifest.write_text(json.dumps({
            "schema": "longxing.collector-contract.v2",
            "dataset_id": task["dataset_id"],
            "updated": True,
        }))
        return SimpleNamespace(returncode=1, stdout="", stderr="source failure")

    monkeypatch.setattr(scheduler.subprocess, "run", fail_after_writing_manifest)
    result = scheduler.execute_task(task, formal_root, retries=1, timeout=1, delay=0)
    assert result["status"] == "BLOCKED"
    assert "source request failed" in result["reason"]
    assert "normalized file missing" in result["reason"]


def test_checkpoint_pass_without_formal_package_is_not_trusted(tmp_path, monkeypatch):
    task = {
        "dataset_id": "research_visits_history",
        "acceptance_tier": "T2_CORPORATE_CONTEXT",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "input_files": {},
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "resume": True,
        "paths": {
            "root": str(tmp_path),
            "raw": str(tmp_path / "raw"),
            "normalized": str(tmp_path / "normalized"),
            "manifest": str(tmp_path / "manifest"),
            "logs": str(tmp_path / "logs"),
            "checkpoint": str(tmp_path / "checkpoint.json"),
        },
    }
    Path(task["paths"]["checkpoint"]).write_text(json.dumps({"status": "PASS"}))
    Path(task["paths"]["raw"]).mkdir()
    calls = []
    monkeypatch.setattr(
        scheduler.subprocess,
        "run",
        lambda *args, **kwargs: calls.append(args[0]) or SimpleNamespace(returncode=0, stdout="", stderr=""),
    )
    result = scheduler.execute_task(task, tmp_path, retries=1, timeout=1, delay=0)
    assert calls
    assert result["status"] == "EMPTY"
    assert result.get("resumed") is not True


def test_shared_collector_tasks_are_dispatched_once(tmp_path, monkeypatch):
    tasks = []
    for dataset_id in ("company_products_technology_patents", "customers_suppliers_orders_capacity_yield"):
        root = tmp_path / dataset_id
        for name in ("raw", "normalized", "manifest", "logs"):
            (root / name).mkdir(parents=True)
        tasks.append({
            "dataset_id": dataset_id,
            "acceptance_tier": "T1_CORE_FACTS",
            "entrypoint": "scripts/collect_company_operating_evidence_cninfo.py",
            "status": "PENDING",
            "paths": {
                "root": str(root),
                "raw": str(root / "raw"),
                "normalized": str(root / "normalized"),
                "manifest": str(root / "manifest"),
                "logs": str(root / "logs"),
                "checkpoint": str(root / "checkpoint.json"),
            },
        })
    calls = []

    def fake_execute(task, *args):
        calls.append(task["dataset_id"])
        task["status"] = "PARTIAL"
        return task

    monkeypatch.setattr(scheduler, "execute_task", fake_execute)
    plan = scheduler.run_plan(
        {"tasks": tasks, "registered_domains": 2}, tmp_path, True, 2, 1, 1, 0
    )
    assert len(calls) == 1
    assert plan["counts"]["PARTIAL"] == 2


def test_shared_collector_input_block_propagates_to_every_mapped_domain(tmp_path, monkeypatch):
    tasks = []
    for dataset_id in ("company_products_technology_patents", "customers_suppliers_orders_capacity_yield"):
        root = tmp_path / dataset_id
        root.mkdir()
        tasks.append({
            "dataset_id": dataset_id,
            "entrypoint": "scripts/collect_company_operating_evidence_cninfo.py",
            "status": "PENDING",
            "paths": {"root": str(root), "checkpoint": str(root / "checkpoint.json")},
        })

    def fake_execute(task, *args):
        task.update(status="BLOCKED", reason="BLOCKED_INPUT_MISSING: verified date range input")
        return task

    monkeypatch.setattr(scheduler, "execute_task", fake_execute)
    plan = scheduler.run_plan(
        {"tasks": tasks, "registered_domains": 2}, tmp_path, True, 1, 1, 1, 0
    )
    assert [task["status"] for task in plan["tasks"]] == ["BLOCKED", "BLOCKED"]
    assert all("BLOCKED_INPUT_MISSING" in task["reason"] for task in plan["tasks"])


def test_shared_collector_package_block_keeps_domain_error_reason(tmp_path, monkeypatch):
    tasks = []
    for dataset_id in ("company_products_technology_patents", "customers_suppliers_orders_capacity_yield"):
        root = tmp_path / dataset_id
        root.mkdir()
        tasks.append({
            "dataset_id": dataset_id,
            "entrypoint": "scripts/collect_company_operating_evidence_cninfo.py",
            "status": "PENDING",
            "paths": {"root": str(root), "checkpoint": str(root / "checkpoint.json")},
        })

    def fake_execute(task, *args):
        task.update(status="PASS", _manifest_snapshot_before_execution={})
        return task

    monkeypatch.setattr(scheduler, "execute_task", fake_execute)
    monkeypatch.setattr(
        scheduler,
        "formal_package_result",
        lambda *args: {"status": "BLOCKED", "errors": ["domain package failed validation"]},
    )
    plan = scheduler.run_plan(
        {"tasks": tasks, "registered_domains": 2}, tmp_path, True, 1, 1, 1, 0
    )
    assert plan["tasks"][1]["status"] == "BLOCKED"
    assert plan["tasks"][1]["reason"] == "domain package failed validation"


def test_command_uses_iso_dates_for_cninfo_and_bounded_page_limits(tmp_path):
    task = {
        "dataset_id": "announcement_fulltext_pdf_archive",
        "entrypoint": "scripts/collect_cninfo_announcements.py",
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "input_files": {},
        "paths": {"raw": str(tmp_path / "raw"), "root": str(tmp_path)},
    }
    command = scheduler.build_command(task, tmp_path)
    assert command[command.index("--start-date") + 1] == "2026-12-22"
    assert command[command.index("--end-date") + 1] == "2026-12-23"
    assert command[command.index("--max-pages") + 1] == "1"
    assert command[command.index("--page-size") + 1] == "1"


def test_price_limit_input_builder_receives_iso_dates(tmp_path):
    task = {
        "dataset_id": "historical_price_limit_rules",
        "entrypoint": "scripts/collect_historical_price_limit_st_rules.py",
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
        "input_files": {},
        "paths": {"raw": str(tmp_path / "raw"), "root": str(tmp_path)},
    }
    command = scheduler.build_command(task, tmp_path)
    assert command[command.index("--start-date") + 1] == "2026-12-22"
    assert command[command.index("--end-date") + 1] == "2026-12-23"
