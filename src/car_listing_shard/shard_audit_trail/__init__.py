"""M7: SQLite WAL audit ledger verifying zero zombie vehicles, shard counts, and rollback integrity."""

from car_listing_shard.shard_audit_trail.contracts import (
    ISSUANCE_MODE_AUTO,
    ISSUANCE_MODE_QUIESCE,
    ISSUANCE_MODE_SNAPSHOT,
    ROLLBACK_AUDIT_CALIBER,
    VERDICT_BOUND_SNAPSHOT,
    VERDICT_DEFERRED_QUIESCENCE,
    VERDICT_FINAL_EFFECTIVE,
    AdjudicationDecision,
    AuditFinding,
    RollbackAuditCertificate,
    RollbackVersionBinding,
    ShardAuditReport,
    ShardIntegrityCheck,
    TombstoneCoverageEntry,
)
from car_listing_shard.shard_audit_trail.rollback_audit import (
    QuiescenceObservation,
    RollbackAuditIssuer,
    adjudicate_issuance,
    issue_rollback_audit,
    issue_rollback_audit_certificate,
    read_tombstone_watermark,
    wait_for_tombstone_quiescence,
)
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService

__all__ = [
    "AdjudicationDecision",
    "AuditFinding",
    "ISSUANCE_MODE_AUTO",
    "ISSUANCE_MODE_QUIESCE",
    "ISSUANCE_MODE_SNAPSHOT",
    "QuiescenceObservation",
    "ROLLBACK_AUDIT_CALIBER",
    "RollbackAuditCertificate",
    "RollbackAuditIssuer",
    "RollbackVersionBinding",
    "ShardAuditReport",
    "ShardAuditTrailService",
    "ShardIntegrityCheck",
    "TombstoneCoverageEntry",
    "VERDICT_BOUND_SNAPSHOT",
    "VERDICT_DEFERRED_QUIESCENCE",
    "VERDICT_FINAL_EFFECTIVE",
    "adjudicate_issuance",
    "issue_rollback_audit",
    "issue_rollback_audit_certificate",
    "read_tombstone_watermark",
    "wait_for_tombstone_quiescence",
]
