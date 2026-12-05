"""Data contracts for multi-shard atomic rollback plans, tickets, and cache tokens."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class CacheControlState:
    """Live cache invalidation token observed by downstream retrievers."""

    scope_key: str
    cache_epoch: int
    policy_digest: str
    updated_at_ms: int
    last_reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RollbackPlan:
    """Validated rollback request targeting one or more regional shards."""

    target_generation_id: str | None
    shard_keys: tuple[str, ...]
    actor: str
    reason: str
    policy_tag: str = "rollback_guard"

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["shard_keys"] = list(self.shard_keys)
        return payload


@dataclass(frozen=True)
class ShardRevertDetail:
    """Single-shard state transition performed as part of an atomic rollback."""

    shard_key: str
    from_generation_id: str
    to_generation_id: str
    from_version: int
    to_version: int
    target_manifest_checksum: str
    reactivated_tombstone_vins: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["reactivated_tombstone_vins"] = list(self.reactivated_tombstone_vins)
        return payload


@dataclass
class RollbackTicket:
    """Auditable multi-shard rollback certificate with cache invalidation proof."""

    ticket_id: str
    executed_at_ms: int
    actor: str
    reason: str
    cache_epoch_before: int
    cache_epoch_after: int
    policy_digest: str
    ticket_checksum: str
    reverted_shards: list[ShardRevertDetail] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "executed_at_ms": self.executed_at_ms,
            "actor": self.actor,
            "reason": self.reason,
            "cache_epoch_before": self.cache_epoch_before,
            "cache_epoch_after": self.cache_epoch_after,
            "policy_digest": self.policy_digest,
            "ticket_checksum": self.ticket_checksum,
            "reverted_shard_count": len(self.reverted_shards),
            "reverted_shards": [item.to_dict() for item in self.reverted_shards],
        }
