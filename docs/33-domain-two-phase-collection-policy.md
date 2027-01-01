# 33-domain two-phase collection and acceptance policy

## Purpose

Prevent the circular gate that required full-history evidence before collection could start.

## Phase A — collector capability preflight

The 33-domain preflight checks collector entrypoints, live bounded source probes, raw/normalized parity, durable checkpoints, unit tests, and forced-kill/resume evidence.

A result of 33/33 READY authorizes entry into Phase B. It does not claim full-history coverage, strict PIT readiness, or CONTRACT-v2 acceptance.

## Phase B — staged historical acquisition

Historical acquisition is allowed only after Phase A is 33/33 READY. It runs in isolated GitHub Actions jobs and artifact namespaces, in resumable bounded shards. It must:

- retain immutable raw records and normalized records;
- persist task-level checkpoints and retry only failed/incomplete tasks;
- record provider pagination/end-of-stream evidence and universe reconciliation;
- preserve source timestamps as supplied; do not infer publication time from report/signature/web timestamps;
- publish one CONTRACT-v2 package per domain only when its evidence is complete;
- keep partial, empty-unverified, failed, and credential-blocked states distinct.

This is validation acquisition on feature branches / Actions artifacts only. It does not merge main, deploy, or publish production data. No single shard may mark a domain complete unless the source's full expected universe/window has been reconciled.

## Contract interpretation amendment

Read `docs/33-domain-contract-v2-pragmatic-amendment.md` together with this workflow policy. The amendment replaces one-size-fits-all evidence mechanics with source-appropriate evidence and separates collection acceptance from strict PIT readiness. It does not permit bounded smoke or partial coverage to be reported as full-history PASS. The validator must be updated to implement the amendment before the revised standard is considered active.

## Phase C — formal CONTRACT-v2 acceptance

The unified validator consumes only dedicated full-history CONTRACT-v2 packages. It checks complete coverage, pagination termination, raw/normalized lineage, PIT evidence, hashes, and forced-kill/resume evidence. Bounded smoke packages remain ineligible.

A domain that fails remains resumable and is re-collected; no gate is waived and no synthetic evidence is allowed.

## Gate transition

The correct dependency is:

33/33 READY -> staged historical acquisition -> CONTRACT-v2 validation

Never:

CONTRACT-v2 PASS -> permission to begin historical acquisition

## Operational safety

Do not merge, deploy, or expose the artifacts as production research data as part of this workflow. Keep API credentials in GitHub Actions Secrets only.

## Registry-driven scheduler

`scripts/unified_collection_scheduler.py` produces a dry-run plan by default. It emits a separate raw, normalized, manifest, log, and checkpoint directory per registered domain, dispatches domains that share a selected collector entrypoint only once, and requires real input files for file-driven collectors. It does not create sample security lists, calendars, quarters, or feeds.

Execution requires `--execute --bounded` plus explicit ISO `--start` and `--end` dates no more than eight calendar days apart. Full-range execution is intentionally disabled in this scheduler. File inputs must be supplied through `--inputs-json`; `--domains` and `--group` limit a run, and `--resume` trusts a prior PASS only after revalidating the formal CONTRACT-v2 package. A collector exit code of zero without a valid formal package is reported as PARTIAL or EMPTY (unverified), never PASS.

Example plan-only invocation:

```sh
python scripts/unified_collection_scheduler.py --domains announcement_fulltext_pdf_archive --start 2026-12-22 --end 2026-12-23
```
