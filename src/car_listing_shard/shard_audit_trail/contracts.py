"""Data contracts for cross-module shard integrity verification and audit ledgers."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


# Issuance caliber: every certificate for one rollback order is signed under this fixed
# caliber so retries can never produce a second, differently-scoped valid result.
ROLLBACK_AUDIT_CALIBER = "rollback_order_audit_v1"

# Issuance modes for the concurrency adjudication protocol.
ISSUANCE_MODE_AUTO = "auto"
ISSUANCE_MODE_QUIESCE = "quiesce"
ISSUANCE_MODE_SNAPSHOT = "snapshot"

# Adjudication verdicts describing whether the signed boundary represents the final state.
VERDICT_FINAL_EFFECTIVE = "final_effective_state"
VERDICT_BOUND_SNAPSHOT = "bound_snapshot"
VERDICT_DEFERRED_QUIESCENCE = "deferred_quiescence"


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


@dataclass(frozen=True)
class TombstoneCoverageEntry:
    """One exact delisting ledger record bound to a rollback audit issuance boundary."""

    vin: str
    shard_key: str
    reason: str
    sold_at_ms: int
    marked_at_ms: int
    status: str
    journal_seq: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "TombstoneCoverageEntry":
        return cls(
            vin=str(payload["vin"]),
            shard_key=str(payload["shard_key"]),
            reason=str(payload.get("reason", "sold")),
            sold_at_ms=int(payload.get("sold_at_ms", 0)),
            marked_at_ms=int(payload.get("marked_at_ms", 0)),
            status=str(payload.get("status", "active_tombstone")),
            journal_seq=payload.get("journal_seq"),
        )


@dataclass(frozen=True)
class RollbackVersionBinding:
    """Pairing of one rollback recovery transition with the live pointer and delist records."""

    shard_key: str
    ticket_id: str
    transition_id: int | None
    rollback_from_generation_id: str | None
    rollback_to_generation_id: str
    rollback_from_version: int
    rollback_to_version: int
    target_manifest_checksum: str
    active_generation_id: str | None
    active_pointer_version: int | None
    active_manifest_checksum: str | None
    version_matches_rollback: bool
    checksum_valid: bool
    doc_count_consistent: bool
    registered_doc_count: int
    manifest_doc_count: int
    searchable_doc_count: int
    physical_zombie_vins: tuple[str, ...]
    applicable_tombstone_vins: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["physical_zombie_vins"] = list(self.physical_zombie_vins)
        payload["applicable_tombstone_vins"] = list(self.applicable_tombstone_vins)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "RollbackVersionBinding":
        return cls(
            shard_key=str(payload["shard_key"]),
            ticket_id=str(payload["ticket_id"]),
            transition_id=payload.get("transition_id"),
            rollback_from_generation_id=payload.get("rollback_from_generation_id"),
            rollback_to_generation_id=str(payload["rollback_to_generation_id"]),
            rollback_from_version=int(payload["rollback_from_version"]),
            rollback_to_version=int(payload["rollback_to_version"]),
            target_manifest_checksum=str(payload.get("target_manifest_checksum", "")),
            active_generation_id=payload.get("active_generation_id"),
            active_pointer_version=payload.get("active_pointer_version"),
            active_manifest_checksum=payload.get("active_manifest_checksum"),
            version_matches_rollback=bool(payload.get("version_matches_rollback")),
            checksum_valid=bool(payload.get("checksum_valid")),
            doc_count_consistent=bool(payload.get("doc_count_consistent")),
            registered_doc_count=int(payload.get("registered_doc_count", 0)),
            manifest_doc_count=int(payload.get("manifest_doc_count", 0)),
            searchable_doc_count=int(payload.get("searchable_doc_count", 0)),
            physical_zombie_vins=tuple(payload.get("physical_zombie_vins", ())),
            applicable_tombstone_vins=tuple(payload.get("applicable_tombstone_vins", ())),
        )


@dataclass(frozen=True)
class AdjudicationDecision:
    """System verdict on whether the signed boundary can represent the final effective state."""

    mode: str
    verdict: str
    represents_final_state: bool
    policy: str
    basis_codes: tuple[str, ...]
    basis_messages: tuple[str, ...]
    poll_count: int
    waited_ms: int
    settle_window_ms: float
    poll_interval_ms: float
    observed_journal_events: int
    movement_revalidations: int
    watermark_start: dict[str, Any]
    watermark_stable: dict[str, Any] | None
    watermark_signing: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["basis_codes"] = list(self.basis_codes)
        payload["basis_messages"] = list(self.basis_messages)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "AdjudicationDecision":
        return cls(
            mode=str(payload.get("mode", ISSUANCE_MODE_AUTO)),
            verdict=str(payload.get("verdict", VERDICT_FINAL_EFFECTIVE)),
            represents_final_state=bool(payload.get("represents_final_state", False)),
            policy=str(payload.get("policy", "")),
            basis_codes=tuple(payload.get("basis_codes", ())),
            basis_messages=tuple(payload.get("basis_messages", ())),
            poll_count=int(payload.get("poll_count", 0)),
            waited_ms=int(payload.get("waited_ms", 0)),
            settle_window_ms=float(payload.get("settle_window_ms", 0.0)),
            poll_interval_ms=float(payload.get("poll_interval_ms", 0.0)),
            observed_journal_events=int(payload.get("observed_journal_events", 0)),
            movement_revalidations=int(payload.get("movement_revalidations", 0)),
            watermark_start=dict(payload.get("watermark_start", {})),
            watermark_stable=payload.get("watermark_stable"),
            watermark_signing=dict(payload.get("watermark_signing", {})),
        )


@dataclass
class RollbackAuditCertificate:
    """Immutable-ish audit certificate issued for exactly one rollback order."""

    certificate_id: str
    order_id: str
    ticket_id: str
    caliber: str
    issued_at_ms: int
    audit_started_at_ms: int
    adjudication: AdjudicationDecision
    version_bindings: list[RollbackVersionBinding] = field(default_factory=list)
    tombstone_records: list[TombstoneCoverageEntry] = field(default_factory=list)
    tombstone_watermark: dict[str, Any] = field(default_factory=dict)
    shard_checks: list[ShardIntegrityCheck] = field(default_factory=list)
    findings: list[AuditFinding] = field(default_factory=list)
    active_shard_count: int = 0
    total_live_docs: int = 0
    total_physical_zombies: int = 0
    mismatch_count: int = 0
    coverage_complete: bool = True
    passed: bool = False
    report_checksum: str = ""
    replayed: bool = False

    @property
    def audit_id(self) -> str:
        """Compatibility alias so the certificate can be stored in `audit_records`."""
        return self.certificate_id

    @property
    def rollback_order_id(self) -> str:
        """Domain alias for the stable rollback order key."""
        return self.order_id

    @property
    def tombstone_vins(self) -> tuple[str, ...]:
        """All delisting VINs covered by this issuance boundary (sorted, de-duplicated)."""
        return tuple(sorted({entry.vin.upper() for entry in self.tombstone_records}))

    @property
    def covered_tombstone_vins(self) -> tuple[str, ...]:
        return self.tombstone_vins

    def to_dict(self) -> dict[str, Any]:
        return {
            "certificate_id": self.certificate_id,
            "audit_id": self.certificate_id,
            "order_id": self.order_id,
            "rollback_order_id": self.order_id,
            "ticket_id": self.ticket_id,
            "rollback_ticket_id": self.ticket_id,
            "caliber": self.caliber,
            "issued_at_ms": self.issued_at_ms,
            "audit_started_at_ms": self.audit_started_at_ms,
            "adjudication": self.adjudication.to_dict(),
            "version_bindings": [b.to_dict() for b in self.version_bindings],
            "rollback_bindings": [b.to_dict() for b in self.version_bindings],
            "tombstone_records": [t.to_dict() for t in self.tombstone_records],
            "tombstone_vins": list(self.tombstone_vins),
            "covered_tombstone_vins": list(self.covered_tombstone_vins),
            "tombstone_watermark": dict(self.tombstone_watermark),
            "shard_checks": [c.to_dict() for c in self.shard_checks],
            "findings": [f.to_dict() for f in self.findings],
            "active_shard_count": self.active_shard_count,
            "total_live_docs": self.total_live_docs,
            "total_physical_zombies": self.total_physical_zombies,
            "mismatch_count": self.mismatch_count,
            "coverage_complete": self.coverage_complete,
            "passed": self.passed,
            "report_checksum": self.report_checksum,
            "replayed": self.replayed,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "RollbackAuditCertificate":
        return cls(
            certificate_id=str(payload["certificate_id"]),
            order_id=str(payload["order_id"]),
            ticket_id=str(payload["ticket_id"]),
            caliber=str(payload.get("caliber", ROLLBACK_AUDIT_CALIBER)),
            issued_at_ms=int(payload.get("issued_at_ms", 0)),
            audit_started_at_ms=int(payload.get("audit_started_at_ms", payload.get("issued_at_ms", 0))),
            adjudication=AdjudicationDecision.from_dict(payload["adjudication"]),
            version_bindings=[
                RollbackVersionBinding.from_dict(item) for item in payload.get("version_bindings", [])
            ],
            tombstone_records=[
                TombstoneCoverageEntry.from_dict(item) for item in payload.get("tombstone_records", [])
            ],
            tombstone_watermark=dict(payload.get("tombstone_watermark", {})),
            shard_checks=[
                ShardIntegrityCheck(
                    shard_key=str(c["shard_key"]),
                    generation_id=str(c["generation_id"]),
                    pointer_version=int(c["pointer_version"]),
                    registered_doc_count=int(c["registered_doc_count"]),
                    manifest_doc_count=int(c["manifest_doc_count"]),
                    searchable_doc_count=int(c["searchable_doc_count"]),
                    physical_zombie_vins=tuple(c.get("physical_zombie_vins", ())),
                    checksum_valid=bool(c["checksum_valid"]),
                    doc_count_consistent=bool(c["doc_count_consistent"]),
                )
                for c in payload.get("shard_checks", [])
            ],
            findings=[
                AuditFinding(
                    severity=str(f["severity"]),
                    code=str(f["code"]),
                    shard_key=str(f.get("shard_key", "*")),
                    message=str(f.get("message", "")),
                )
                for f in payload.get("findings", [])
            ],
            active_shard_count=int(payload.get("active_shard_count", 0)),
            total_live_docs=int(payload.get("total_live_docs", 0)),
            total_physical_zombies=int(payload.get("total_physical_zombies", 0)),
            mismatch_count=int(payload.get("mismatch_count", 0)),
            coverage_complete=bool(payload.get("coverage_complete", True)),
            passed=bool(payload.get("passed", False)),
            report_checksum=str(payload.get("report_checksum", "")),
            replayed=bool(payload.get("replayed", False)),
        )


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
