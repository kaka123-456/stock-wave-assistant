#!/usr/bin/env python3
"""Bind coverage reconciliation inputs to content hashes without changing claims."""
from __future__ import annotations
import argparse, hashlib, json
from pathlib import Path
from typing import Any

COVERAGE_FILE_FIELDS = ("expected_units_file", "observed_units_file", "universe_source_snapshot")


def _safe_relative_file(root: Path, value: Any):
    if isinstance(value, dict):
        value = value.get("path")
    if not isinstance(value, str) or not value.strip():
        return None
    candidate = (root / value).resolve()
    try:
        relative = candidate.relative_to(root.resolve()).as_posix()
    except ValueError:
        return None
    return (relative, candidate) if candidate.is_file() else None


def normalize_coverage_evidence(artifact_root: Path) -> dict:
    """Normalize evidence references only; never upgrade completeness or PIT claims."""
    updated_manifests = updated_evidence_files = 0
    skipped_references = []
    for manifest_path in sorted(artifact_root.glob("*/manifest.json")):
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        coverage = manifest.get("coverage")
        if not isinstance(coverage, dict) or not isinstance(coverage.get("evidence"), list):
            continue
        domain_root = manifest_path.parent
        manifest_changed = False
        for index, reference in enumerate(coverage["evidence"]):
            if not isinstance(reference, dict):
                continue
            resolved_evidence = _safe_relative_file(domain_root, reference)
            if resolved_evidence is None:
                continue
            evidence_relative, evidence_path = resolved_evidence
            try:
                evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(evidence, dict):
                continue
            evidence_changed = False
            for field in COVERAGE_FILE_FIELDS:
                resolved = _safe_relative_file(domain_root, evidence.get(field))
                if resolved is None:
                    if evidence.get(field) is not None:
                        skipped_references.append({"dataset_id": manifest.get("dataset_id"), "field": field, "value": evidence.get(field)})
                    continue
                relative, target = resolved
                normalized = {"path": relative, "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}
                if evidence.get(field) != normalized:
                    evidence[field] = normalized
                    evidence_changed = True
            if evidence_changed:
                evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                updated_evidence_files += 1
            digest = hashlib.sha256(evidence_path.read_bytes()).hexdigest()
            normalized_reference = {"path": evidence_relative, "sha256": digest}
            if reference != normalized_reference:
                coverage["evidence"][index] = normalized_reference
                manifest_changed = True
        if manifest_changed:
            manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            updated_manifests += 1
    return {"updated_manifests": updated_manifests, "updated_evidence_files": updated_evidence_files, "skipped_references": skipped_references}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact-root", type=Path, default=Path("artifacts/collectors"))
    args = parser.parse_args()
    print(json.dumps(normalize_coverage_evidence(args.artifact_root), ensure_ascii=False, indent=2))
