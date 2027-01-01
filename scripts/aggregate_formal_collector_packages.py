#!/usr/bin/env python3
"""Aggregate only formal CONTRACT-v2 collector packages for unified acceptance."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

try:
    from scripts.validate_collector_artifact import DATASET_ACCEPTANCE_TIERS, validate
except ModuleNotFoundError:
    from validate_collector_artifact import DATASET_ACCEPTANCE_TIERS, validate


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_package(root: Path, dataset_id: str) -> tuple[Path | None, list[str]]:
    direct = root / dataset_id / "manifest.json"
    candidates: list[Path] = []
    for candidate in ([direct] if direct.is_file() else []) + list(root.rglob("manifest.json")):
        if candidate == direct:
            candidates.append(candidate)
            continue
        try:
            payload = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if payload.get("schema") == "longxing.collector-contract.v2" and payload.get("dataset_id") == dataset_id:
            candidates.append(candidate)
    if not candidates:
        return None, ["formal manifest missing"]
    if len(candidates) > 1:
        return None, ["multiple formal manifests; package ambiguous"]
    return candidates[0], []


def aggregate(root: Path) -> dict:
    packages: list[dict] = []
    for dataset_id, tier in sorted(DATASET_ACCEPTANCE_TIERS.items()):
        manifest, resolution_errors = resolve_package(root, dataset_id)
        if manifest is None:
            packages.append({
                "dataset_id": dataset_id,
                "acceptance_tier": tier,
                "status": "MISSING" if resolution_errors == ["formal manifest missing"] else "BLOCKED",
                "errors": resolution_errors,
            })
            continue
        try:
            payload = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            packages.append({"dataset_id": dataset_id, "acceptance_tier": tier, "status": "BLOCKED", "errors": [str(exc)]})
            continue
        if payload.get("schema") != "longxing.collector-contract.v2":
            packages.append({
                "dataset_id": dataset_id,
                "acceptance_tier": tier,
                "status": "MISSING",
                "errors": ["smoke or non-formal manifest must not enter formal aggregation"],
            })
            continue
        result = validate(manifest, verify_github_runs=False, contract_version="v2")
        packages.append({
            "dataset_id": dataset_id,
            "acceptance_tier": tier,
            "manifest": str(manifest),
            "manifest_sha256": sha256(manifest),
            "status": "PASS" if result["status"] == "PASS" else "BLOCKED",
            "collection_status": result["collection_status"],
            "pit_status": result["pit_status"],
            "errors": result["errors"],
        })
    counts = {state: sum(item["status"] == state for item in packages) for state in ("PASS", "BLOCKED", "MISSING")}
    return {
        "schema": "longxing.formal-33-domain-package-aggregation.v1",
        "registered_domains": len(packages),
        "counts": counts,
        "all_pass": counts["PASS"] == len(packages),
        "packages": packages,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-root", type=Path, default=Path("artifacts/collectors"))
    parser.add_argument("--output-dir", type=Path, default=Path("reports/formal-collector-packages"))
    args = parser.parse_args()
    report = aggregate(args.artifact_root)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    (args.output_dir / "formal-33-domain-packages.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["all_pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
