"""Service facade for atomic multi-shard rollbacks and cache policy invalidation."""

from __future__ import annotations

from typing import Any, Iterable

from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, canonical_digest
from car_listing_shard.generation_pointer.contracts import GenerationHistoryEntry
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.atomic_reverter import execute_atomic_rollback
from car_listing_shard.rollback_coordinator.contracts import (
    CacheControlState,
    RollbackPlan,
    RollbackTicket,
)


class RollbackCoordinatorService:
    """Orchestrates verified multi-shard rollbacks and propagates cache invalidation epochs."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db
        self.pointer_service = GenerationPointerService(ledger_db)

    def current_cache_state(self) -> CacheControlState:
        """Read current cache invalidation epoch and policy digest from SQLite WAL."""
        raw = self.ledger_db.read_cache_state("global")
        return CacheControlState(
            scope_key=str(raw["scope_key"]),
            cache_epoch=int(raw["cache_epoch"]),
            policy_digest=str(raw["policy_digest"]),
            updated_at_ms=int(raw["updated_at_ms"]),
            last_reason=str(raw["last_reason"]),
        )

    def update_serving_policy(self, policy_params: dict[str, Any], reason: str = "policy_change") -> CacheControlState:
        """Invalidate downstream facet/query caches when ranking or routing policy changes (TRAP-54)."""
        digest = f"pol-{canonical_digest(policy_params)[:16]}"
        self.ledger_db.bump_cache_epoch(reason=reason, policy_digest=digest)
        return self.current_cache_state()

    def rollback(
        self,
        target_generation_id: str | None = None,
        shard_keys: Iterable[str] | None = None,
        actor: str = "ops_rollback",
        reason: str = "quality_regression_rollback",
        policy_tag: str = "rollback_guard",
    ) -> RollbackTicket:
        """Execute an atomic multi-shard rollback and immediately invalidate caches."""
        keys = tuple(sorted({k.strip() for k in shard_keys if k.strip()})) if shard_keys else ()
        plan = RollbackPlan(
            target_generation_id=target_generation_id,
            shard_keys=keys,
            actor=actor,
            reason=reason,
            policy_tag=policy_tag,
        )
        return execute_atomic_rollback(self.ledger_db, plan)

    def list_rollback_history(self, limit: int = 50) -> list[GenerationHistoryEntry]:
        """Return historical rollback transitions recorded in pointer_transitions."""
        all_history = self.pointer_service.list_history(limit=limit * 4)
        return [entry for entry in all_history if entry.action == "rollback"][-limit:]

    def preview_rollback_impact(
        self,
        target_generation_id: str | None = None,
        shard_keys: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Inspect which active shards would switch generations without mutating SQLite state."""
        active = self.pointer_service.list_active_pointers()
        filter_set = {k.strip() for k in shard_keys if k.strip()} if shard_keys else None
        selected = [p for p in active if filter_set is None or p.shard_key in filter_set]
        preview_rows: list[dict[str, Any]] = []
        conn = self.ledger_db.connect()
        try:
            for ptr in selected:
                gen_candidates = conn.execute(
                    """
                    SELECT generation_id, doc_count, manifest_checksum
                    FROM shard_generations
                    WHERE shard_key = ?
                    ORDER BY created_at_ms DESC
                    """,
                    (ptr.shard_key,),
                ).fetchall()
                available = [str(r["generation_id"]) for r in gen_candidates]
                resolved = target_generation_id if target_generation_id else (
                    next((g for g in available if g != ptr.generation_id), None)
                )
                preview_rows.append(
                    {
                        "shard_key": ptr.shard_key,
                        "current_generation_id": ptr.generation_id,
                        "current_version": ptr.pointer_version,
                        "target_generation_id": resolved,
                        "target_available": resolved in available if resolved else False,
                        "available_generations": available,
                    }
                )
        finally:
            conn.close()
        return {
            "cache_state": self.current_cache_state().to_dict(),
            "impacted_shard_count": len(preview_rows),
            "shards": preview_rows,
        }
