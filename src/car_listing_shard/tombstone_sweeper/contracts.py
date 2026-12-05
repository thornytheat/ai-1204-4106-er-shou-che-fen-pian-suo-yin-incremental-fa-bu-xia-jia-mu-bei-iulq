"""Data contracts for sold/delisted tombstones and physical shard vacuum compaction."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class TombstoneMarkRequest:
    """Incoming request to tombstone a sold or delisted vehicle VIN."""

    vin: str
    reason: str
    sold_at_ms: int
    shard_key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TombstoneRecord:
    """Persisted tombstone entry inside the SQLite WAL tombstone ledger."""

    vin: str
    shard_key: str
    reason: str
    sold_at_ms: int
    marked_at_ms: int
    swept_generation_id: str | None
    status: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShardVacuumOutcome:
    """Per-shard compaction result showing zombie listings physically purged."""

    shard_key: str
    source_generation_id: str
    compacted_generation_id: str
    docs_before: int
    docs_after: int
    purged_vins: tuple[str, ...]
    zombie_ratio_before: float
    new_pointer_version: int
    new_manifest_checksum: str

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["purged_vins"] = list(self.purged_vins)
        return payload


@dataclass
class SweepBatchReport:
    """Aggregate report returned after vacuum-sweeping one or more shards."""

    compacted_shards: list[ShardVacuumOutcome] = field(default_factory=list)
    skipped_clean_shards: list[str] = field(default_factory=list)
    total_zombies_purged: int = 0
    cache_epoch_after: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "compacted_shard_count": len(self.compacted_shards),
            "skipped_clean_shards": list(self.skipped_clean_shards),
            "total_zombies_purged": self.total_zombies_purged,
            "cache_epoch_after": self.cache_epoch_after,
            "compacted_shards": [item.to_dict() for item in self.compacted_shards],
        }
