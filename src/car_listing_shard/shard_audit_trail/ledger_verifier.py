"""Cross-module verification algorithms for shard manifests, zombie counts, and rollback lineage."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from car_listing_shard.core.shard_ledger_db import canonical_digest, read_json_file
from car_listing_shard.generation_pointer.contracts import GenerationHistoryEntry, ShardPointerState
from car_listing_shard.shard_audit_trail.contracts import AuditFinding, ShardIntegrityCheck


def recompute_manifest_checksum(payload: dict[str, Any]) -> str:
    """Independently recompute canonical SHA-256 digest of a shard manifest file."""
    body = {
        "shard_key": payload["shard_key"],
        "generation_id": payload["generation_id"],
        "batch_seq": int(payload["batch_seq"]),
        "documents": payload.get("documents", {}),
        "term_idf": payload.get("term_idf", {}),
        "tombstoned_vins": list(payload.get("tombstoned_vins", [])),
    }
    return canonical_digest(body)


def verify_single_shard(
    pointer: ShardPointerState,
    active_tombstone_vins: set[str],
    searchable_doc_count: int,
) -> tuple[ShardIntegrityCheck, list[AuditFinding]]:
    """Verify checksum, doc count alignment, and zero-zombie invariant for one active shard."""
    findings: list[AuditFinding] = []
    manifest_file = Path(pointer.manifest_path)

    if not manifest_file.is_file():
        findings.append(
            AuditFinding(
                severity="error",
                code="missing_manifest_file",
                shard_key=pointer.shard_key,
                message=f"Manifest path does not exist: {pointer.manifest_path}",
            )
        )
        check = ShardIntegrityCheck(
            shard_key=pointer.shard_key,
            generation_id=pointer.generation_id,
            pointer_version=pointer.pointer_version,
            registered_doc_count=pointer.doc_count,
            manifest_doc_count=0,
            searchable_doc_count=searchable_doc_count,
            physical_zombie_vins=(),
            checksum_valid=False,
            doc_count_consistent=False,
        )
        return check, findings

    payload = read_json_file(manifest_file)
    recomputed = recompute_manifest_checksum(payload)
    checksum_valid = (
        recomputed == pointer.manifest_checksum
        and payload.get("manifest_checksum") == pointer.manifest_checksum
    )
    if not checksum_valid:
        findings.append(
            AuditFinding(
                severity="error",
                code="manifest_checksum_mismatch",
                shard_key=pointer.shard_key,
                message=(
                    f"Manifest checksum drift on {pointer.shard_key}@{pointer.generation_id}: "
                    f"expected={pointer.manifest_checksum}, actual={recomputed}"
                ),
            )
        )

    docs = payload.get("documents", {})
    manifest_doc_count = len(docs)
    present_vins = {str(v).upper() for v in docs}
    physical_zombies = sorted(present_vins & active_tombstone_vins)
    if physical_zombies:
        findings.append(
            AuditFinding(
                severity="error",
                code="unswept_zombie_listings",
                shard_key=pointer.shard_key,
                message=(
                    f"Found {len(physical_zombies)} physical zombie VINs in "
                    f"{pointer.shard_key}@{pointer.generation_id}: {', '.join(physical_zombies[:5])}"
                ),
            )
        )

    expected_searchable = manifest_doc_count - len(physical_zombies)
    doc_count_consistent = (
        manifest_doc_count == pointer.doc_count and searchable_doc_count == expected_searchable
    )
    if not doc_count_consistent:
        findings.append(
            AuditFinding(
                severity="error",
                code="doc_count_mismatch",
                shard_key=pointer.shard_key,
                message=(
                    f"Count drift on {pointer.shard_key}: registered={pointer.doc_count}, "
                    f"manifest={manifest_doc_count}, searchable={searchable_doc_count}, "
                    f"expected_searchable={expected_searchable}"
                ),
            )
        )

    check = ShardIntegrityCheck(
        shard_key=pointer.shard_key,
        generation_id=pointer.generation_id,
        pointer_version=pointer.pointer_version,
        registered_doc_count=pointer.doc_count,
        manifest_doc_count=manifest_doc_count,
        searchable_doc_count=searchable_doc_count,
        physical_zombie_vins=tuple(physical_zombies),
        checksum_valid=checksum_valid,
        doc_count_consistent=doc_count_consistent,
    )
    return check, findings


def verify_transition_monotonicity(
    history: list[GenerationHistoryEntry],
) -> list[AuditFinding]:
    """Verify pointer versions per shard strictly increment by +1 across publish/vacuum/rollback."""
    findings: list[AuditFinding] = []
    last_version_by_shard: dict[str, int] = {}

    for entry in history:
        prev_expected = last_version_by_shard.get(entry.shard_key, 0)
        if entry.from_version != prev_expected or entry.to_version != entry.from_version + 1:
            findings.append(
                AuditFinding(
                    severity="error",
                    code="non_monotonic_pointer_lineage",
                    shard_key=entry.shard_key,
                    message=(
                        f"Transition #{entry.transition_id} broke version monotonicity: "
                        f"{entry.from_version} -> {entry.to_version} (expected from {prev_expected})"
                    ),
                )
            )
        if entry.action == "rollback" and not entry.ticket_id:
            findings.append(
                AuditFinding(
                    severity="error",
                    code="rollback_missing_ticket",
                    shard_key=entry.shard_key,
                    message=f"Rollback transition #{entry.transition_id} has no audit ticket_id",
                )
            )
        last_version_by_shard[entry.shard_key] = entry.to_version

    return findings
