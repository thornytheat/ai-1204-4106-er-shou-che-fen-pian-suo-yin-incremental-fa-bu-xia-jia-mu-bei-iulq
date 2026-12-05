"""Data contracts for cross-module shard integrity verification and audit ledgers."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class AuditFinding:
    """Single anomaly or warning discovered while verifying shard invariants."""

    severity: str
    code: str
    shard_key: str
    message: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShardIntegrityCheck:
    """Per-shard verification snapshot combining pointer, manifest, tombstone, and search checks."""

    shard_key: str
    generation_id: str
    pointer_version: int
    registered_doc_count: int
    manifest_doc_count: int
    searchable_doc_count: int
    physical_zombie_vins: tuple[str, ...]
    checksum_valid: bool
    doc_count_consistent: bool

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["physical_zombie_vins"] = list(self.physical_zombie_vins)
        return payload


@dataclass
class ShardAuditReport:
    """Persisted audit certificate verifying zero zombie listings and rollback checksums."""

    audit_id: str
    created_at_ms: int
    cache_epoch: int
    policy_digest: str
    active_shard_count: int
    total_live_docs: int
    total_physical_zombies: int
    mismatch_count: int
    rollback_transition_count: int
    passed: bool
    report_checksum: str
    shard_checks: list[ShardIntegrityCheck] = field(default_factory=list)
    findings: list[AuditFinding] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "created_at_ms": self.created_at_ms,
            "cache_epoch": self.cache_epoch,
            "policy_digest": self.policy_digest,
            "active_shard_count": self.active_shard_count,
            "total_live_docs": self.total_live_docs,
            "total_physical_zombies": self.total_physical_zombies,
            "mismatch_count": self.mismatch_count,
            "rollback_transition_count": self.rollback_transition_count,
            "passed": self.passed,
            "report_checksum": self.report_checksum,
            "shard_checks": [c.to_dict() for c in self.shard_checks],
            "findings": [f.to_dict() for f in self.findings],
        }
