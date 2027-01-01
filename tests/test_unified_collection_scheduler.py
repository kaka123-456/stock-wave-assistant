import json
from pathlib import Path

from scripts.unified_collection_scheduler import ADAPTERS, create_plan, load_checkpoint, run_plan


def test_registry_has_33_domains_and_21_adapter_entrypoints(tmp_path):
    registry = json.loads(Path("data/research/33-domain-collector-integration-registry.json").read_text())
    plan = create_plan(tmp_path / "artifacts", registry, "2026-12-22", "2026-12-23", 20, True)
    assert plan["registered_domains"] == 33
    assert plan["collector_entries"] == 21
    assert len({task["paths"]["root"] for task in plan["tasks"]}) == 33
    entrypoints = {collector["entrypoint"] for item in registry["items"] for collector in item["collectors"]}
    assert entrypoints == set(ADAPTERS)


def test_pass_checkpoint_is_resumed_without_rerun(tmp_path):
    task = {
        "dataset_id": "demo",
        "entrypoint": "scripts/collect_research_visits_history.py",
        "status": "PENDING",
        "start": "2026-12-22",
        "end": "2026-12-23",
        "bounded": True,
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
    plan = run_plan(plan, tmp_path, True, 1, 1, 1, 0)
    assert plan["tasks"][0]["status"] == "PASS"
    assert plan["tasks"][0]["resumed"] is True


def test_missing_adapter_is_blocked_not_executed(tmp_path):
    registry = {
        "items": [{
            "dataset_id": "demo",
            "acceptance_tier": "T2_CORPORATE_CONTEXT",
            "collectors": [{"entrypoint": "scripts/not_a_real_collector.py"}],
        }]
    }
    plan = create_plan(tmp_path, registry, "2026-12-22", "2026-12-23", 1, True)
    plan = run_plan(plan, tmp_path, True, 1, 1, 1, 0)
    assert plan["tasks"][0]["status"] == "BLOCKED"
