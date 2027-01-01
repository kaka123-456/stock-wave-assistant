import json
from pathlib import Path
from types import SimpleNamespace

from scripts import unified_collection_scheduler as scheduler


def test_registry_has_33_domains_and_21_adapter_entrypoints(tmp_path):
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    plan = scheduler.create_plan(tmp_path / "artifacts", registry, "2026-12-22", "2026-12-23", 20, True)
    assert plan["registered_domains"] == 33
    assert plan["collector_entries"] == 21
    assert len({task["paths"]["root"] for task in plan["tasks"]}) == 33
    entrypoints = {collector["entrypoint"] for item in registry["items"] for collector in item["collectors"]}
    assert entrypoints == set(scheduler.ADAPTERS)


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
