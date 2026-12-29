import json
from pathlib import Path

from scripts.aggregate_33_domain_smoke_results import aggregate

def test_rollup_maps_bounded_source_smoke_to_all_33_domains_without_claiming_contract_pass(tmp_path):
    registry = Path("data/research/33-domain-collector-integration-registry.json")
    payload = json.loads(registry.read_text(encoding="utf-8"))
    result_dir = tmp_path / "pr188"
    result_dir.mkdir()
    (result_dir / "smoke-result.json").write_text(json.dumps({
        "pull_request": 188,
        "dataset_ids": [item["dataset_id"] for item in payload["items"]],
        "status": "ACQUIRED_BOUNDED_SAMPLE",
        "sample_row_count": 1,
    }), encoding="utf-8")
    report = aggregate(registry, tmp_path)
    assert report["registered_domains"] == 33
    assert report["counts"]["ACQUIRED_BOUNDED_SAMPLE"] == 33
    assert report["all_33_have_bounded_sample"] is True
    assert report["contract_pass_count"] == 0

def test_rollup_does_not_treat_empty_or_missing_smoke_as_acquired(tmp_path):
    registry = Path("data/research/33-domain-collector-integration-registry.json")
    payload = json.loads(registry.read_text(encoding="utf-8"))
    result_dir = tmp_path / "pr154"
    result_dir.mkdir()
    (result_dir / "smoke-result.json").write_text(json.dumps({
        "pull_request": 154,
        "dataset_ids": [payload["items"][0]["dataset_id"]],
        "status": "EMPTY_UNVERIFIED",
        "sample_row_count": 0,
    }), encoding="utf-8")
    report = aggregate(registry, tmp_path)
    assert report["counts"]["EMPTY_UNVERIFIED"] == 1
    assert report["counts"]["MISSING_SMOKE_EVIDENCE"] == 32
    assert report["all_33_have_bounded_sample"] is False
