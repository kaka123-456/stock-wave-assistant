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


def test_rollup_does_not_hide_failed_probe_when_another_probe_acquired_rows(tmp_path):
    registry = Path("data/research/33-domain-collector-integration-registry.json")
    payload = json.loads(registry.read_text(encoding="utf-8"))
    dataset_id = payload["items"][0]["dataset_id"]
    result_dir = tmp_path / "results"
    result_dir.mkdir()
    for pr, status, rows in ((188, "ACQUIRED_BOUNDED_SAMPLE", 3), (190, "SOURCE_ERROR", 0)):
        (result_dir / f"pr{pr}-smoke-result.json").write_text(json.dumps({
            "pull_request": pr, "dataset_ids": [dataset_id],
            "status": status, "sample_row_count": rows,
        }), encoding="utf-8")
    report = aggregate(registry, tmp_path)
    result = next(x for x in report["results"] if x["dataset_id"] == dataset_id)
    assert result["smoke_status"] == "BOUNDED_PARTIAL"
    assert result["sample_rows"] == 3
    assert result["blocked_evidence_count"] == 1
    assert report["counts"]["BOUNDED_PARTIAL"] == 1
    assert report["contract_pass_count"] == 0


def test_rollup_exposes_missing_bounded_adapter_instead_of_ignoring_it(tmp_path):
    registry = Path("data/research/33-domain-collector-integration-registry.json")
    payload = json.loads(registry.read_text(encoding="utf-8"))
    dataset_id = payload["items"][0]["dataset_id"]
    result_dir = tmp_path / "results"
    result_dir.mkdir()
    (result_dir / "smoke-result.json").write_text(json.dumps({
        "pull_request": 188, "dataset_ids": [dataset_id],
        "status": "SKIPPED_NO_BOUNDED_ADAPTER", "sample_row_count": 0,
    }), encoding="utf-8")
    report = aggregate(registry, tmp_path)
    result = next(x for x in report["results"] if x["dataset_id"] == dataset_id)
    assert result["smoke_status"] == "NO_BOUNDED_ADAPTER"
    assert report["counts"]["NO_BOUNDED_ADAPTER"] == 1


def test_rollup_keeps_partial_status_when_input_is_already_partial(tmp_path):
    registry = Path("data/research/33-domain-collector-integration-registry.json")
    payload = json.loads(registry.read_text(encoding="utf-8"))
    dataset_id = payload["items"][0]["dataset_id"]
    result_dir = tmp_path / "results"
    result_dir.mkdir()
    (result_dir / "partial-smoke-result.json").write_text(json.dumps({
        "pull_request": 188, "dataset_ids": [dataset_id],
        "status": "BOUNDED_PARTIAL", "sample_row_count": 2,
    }), encoding="utf-8")
    report = aggregate(registry, tmp_path)
    result = next(x for x in report["results"] if x["dataset_id"] == dataset_id)
    assert result["smoke_status"] == "BOUNDED_PARTIAL"
    assert result["sample_rows"] == 2
