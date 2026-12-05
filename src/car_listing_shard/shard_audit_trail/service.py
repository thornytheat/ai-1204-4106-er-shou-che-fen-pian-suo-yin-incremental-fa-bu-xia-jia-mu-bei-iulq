"""Service facade for cross-module shard auditing and SQLite WAL audit ledger persistence."""

from __future__ import annotations

import json
import time
from typing import Any

from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, canonical_digest
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.shard_audit_trail.contracts import (
    AuditFinding,
    ShardAuditReport,
    ShardIntegrityCheck,
)
from car_listing_shard.shard_audit_trail.ledger_verifier import (
    verify_single_shard,
    verify_transition_monotonicity,
)
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService


class ShardAuditTrailService:
    """Verifies active shard pointers, tombstones, retrieval counts, and rollback lineage."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db
        self.pointer_service = GenerationPointerService(ledger_db)
        self.tombstone_service = TombstoneSweeperService(ledger_db)
        self.rollback_service = RollbackCoordinatorService(ledger_db)
        self.retriever_service = FacetRetrieverService(ledger_db)

    def run_audit(self, persist: bool = True) -> ShardAuditReport:
        """Execute full cross-module integrity audit and persist result in SQLite WAL."""
        now_ms = int(time.time() * 1000)
        pointers = self.pointer_service.list_active_pointers()
        cache_state = self.rollback_service.current_cache_state()
        history = self.pointer_service.list_history(limit=500)
        rollback_history = self.rollback_service.list_rollback_history(limit=200)

        shard_checks: list[ShardIntegrityCheck] = []
        findings: list[AuditFinding] = []
        total_live_docs = 0
        total_zombies = 0

        for ptr in pointers:
            region_bucket, price_band = ptr.shard_key.split("__", 1)
            active_tombs = self.tombstone_service.get_active_tombstone_vins(ptr.shard_key)
            search_resp = self.retriever_service.search(
                FacetSearchQuery(
                    region_bucket=region_bucket,
                    price_band=price_band,
                    top_k=10000,
                ),
                use_cache=False,
            )
            searchable_count = search_resp.eval_summary.matched_count if search_resp.eval_summary else 0
            check, shard_findings = verify_single_shard(
                pointer=ptr,
                active_tombstone_vins=active_tombs,
                searchable_doc_count=searchable_count,
            )
            shard_checks.append(check)
            findings.extend(shard_findings)
            total_live_docs += check.searchable_doc_count
            total_zombies += len(check.physical_zombie_vins)

        lineage_findings = verify_transition_monotonicity(history)
        findings.extend(lineage_findings)

        mismatch_count = sum(
            1 for f in findings if f.code != "unswept_zombie_listings" and f.severity == "error"
        )
        passed = (total_zombies == 0) and (mismatch_count == 0) and (len(pointers) > 0)
        if not pointers:
            findings.append(
                AuditFinding(
                    severity="warning",
                    code="no_active_shards",
                    shard_key="*",
                    message="No active shard pointers registered yet",
                )
            )

        digest_seed = {
            "created_at_ms": now_ms,
            "cache_epoch": cache_state.cache_epoch,
            "policy_digest": cache_state.policy_digest,
            "checks": [c.to_dict() for c in shard_checks],
            "findings": [f.to_dict() for f in findings],
        }
        report_checksum = canonical_digest(digest_seed)
        audit_id = f"aud-{report_checksum[:12]}"

        report = ShardAuditReport(
            audit_id=audit_id,
            created_at_ms=now_ms,
            cache_epoch=cache_state.cache_epoch,
            policy_digest=cache_state.policy_digest,
            active_shard_count=len(pointers),
            total_live_docs=total_live_docs,
            total_physical_zombies=total_zombies,
            mismatch_count=mismatch_count,
            rollback_transition_count=len(rollback_history),
            passed=passed,
            report_checksum=report_checksum,
            shard_checks=shard_checks,
            findings=findings,
        )

        if persist:
            with self.ledger_db.transaction(immediate=True) as conn:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO audit_records (
                        audit_id, created_at_ms, active_shard_count, zombie_count,
                        mismatch_count, passed, checksum, report_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        report.audit_id,
                        report.created_at_ms,
                        report.active_shard_count,
                        report.total_physical_zombies,
                        report.mismatch_count,
                        1 if report.passed else 0,
                        report.report_checksum,
                        json.dumps(report.to_dict(), ensure_ascii=False, sort_keys=True),
                    ),
                )

        return report

    def list_audit_records(self, limit: int = 20) -> list[dict[str, Any]]:
        """Retrieve recent persisted audit certificates from SQLite WAL."""
        conn = self.ledger_db.connect()
        try:
            rows = conn.execute(
                """
                SELECT audit_id, created_at_ms, active_shard_count, zombie_count,
                       mismatch_count, passed, checksum, report_json
                FROM audit_records
                ORDER BY created_at_ms DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            records: list[dict[str, Any]] = []
            for row in rows:
                records.append(
                    {
                        "audit_id": str(row["audit_id"]),
                        "created_at_ms": int(row["created_at_ms"]),
                        "active_shard_count": int(row["active_shard_count"]),
                        "zombie_count": int(row["zombie_count"]),
                        "mismatch_count": int(row["mismatch_count"]),
                        "passed": bool(row["passed"]),
                        "checksum": str(row["checksum"]),
                        "report": json.loads(str(row["report_json"])),
                    }
                )
            return records
        finally:
            conn.close()
