import json
from pathlib import Path

from scripts.unified_collection_scheduler import (
    ADAPTERS,
    create_task_plan,
    run_plan,
)


def test_registry_plan_has_all_domains_and_isolated_paths(tmp_path):
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    plan = create_task_plan(registry, tmp_path / "artifacts", start="2026-01-01", end="2026-12-31", shard_count=20, bounded=True)
    assert plan["registered_domains"] == 33
    assert plan["collector_entries"] == 21
    assert len(plan["tasks"]) == 33
    roots = {task["paths"]["root"] for task in plan["tasks"]}
    assert len(roots) == 33
    assert all(task["status"] in {"PENDING", "BLOCKED"} for task in plan["tasks"])


def test_checkpoint_resume_does_not_rerun_pass_task(tmp_path):
    task = {
        "dataset_id": "demo",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "status": "PENDING",
        "start": "2026-12-22",
        "end": "2026-12-23",
        "paths": {
            "root": str(tmp_path),
            "raw": str(tmp_path / "raw"),
            "normalized": str(tmp_path / "normalized"),
            "manifest": str(tmp_path / "manifest"),
            "logs": str(tmp_path / "logs"),
            "checkpoint": str(tmp_path / "checkpoint.json"),
        },
    }
    tmp_path.mkdir(parents=True, exist_ok=True)
    Path(task["paths"]["checkpoint"]).write_text(json.dumps({"status": "PASS", "completed_shards": [0]}))
    plan = {"tasks": [task], "registered_domains": 1}
    resumed = run_plan(plan, formal_root=tmp_path, execute=True, workers=1, retries=1, timeout=1, delay=0)
    assert resumed["tasks"][0]["status"] == "PASS"
    assert resumed["tasks"][0]["resumed"] is True


def test_every_registry_entrypoint_has_a_parameter_adapter():
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    entrypoints = {
        collector["entrypoint"]
        for item in registry["items"]
        for collector in item["collectors"]
    }
    assert len(entrypoints) == 21
    assert entrypoints == set(ADAPTERS)


def test_missing_entrypoint_is_blocked_without_placeholder_execution(tmp_path):
    task = {
        "dataset_id": "missing",
        "entrypoint": "scripts/does_not_exist.py",
        "status": "PENDING",
        "start": "2026-01-01",
        "end": "2026-12-31",
        "paths": {
            "root": str(tmp_path),
            "raw": str(tmp_path / "raw"),
            "normalized": str(tmp_path / "normalized"),
            "manifest": str(tmp_path / "manifest"),
            "logs": str(tmp_path / "logs"),
            "checkpoint": str(tmp_path / "checkpoint.json"),
        },
    }
    plan = {"tasks": [task], "registered_domains": 1}
    result = run_plan(plan, formal_root=tmp_path, execute=True, workers=1, retries=1, timeout=1, delay=0)
    assert result["tasks"][0]["status"] == "BLOCKED"
