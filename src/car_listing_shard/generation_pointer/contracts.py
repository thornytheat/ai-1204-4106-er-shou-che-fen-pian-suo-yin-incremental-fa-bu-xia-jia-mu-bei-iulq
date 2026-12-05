"""Data contracts for active shard generation pointers and optimistic commits."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class PointerCommitRequest:
    """Optimistic pointer switch request for one regional x price-band shard."""

    shard_key: str
    generation_id: str
    expected_version: int
    manifest_checksum: str
    actor: str = "release_pipeline"
    policy_tag: str = "standard"
    reason: str = "incremental_publish"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShardPointerState:
    """Current live pointer metadata for one shard in SQLite WAL."""

    shard_key: str
    generation_id: str
    pointer_version: int
    manifest_checksum: str
    manifest_path: str
    batch_seq: int
    doc_count: int
    updated_at_ms: int
    actor: str
    policy_tag: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class GenerationHistoryEntry:
    """Append-only transition record capturing a shard pointer publish or rollback."""

    transition_id: int
    shard_key: str
    from_generation_id: str | None
    to_generation_id: str
    from_version: int
    to_version: int
    action: str
    actor: str
    reason: str
    ticket_id: str | None
    created_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BatchCommitResult:
    """Atomic batch publish outcome across one or more shards."""

    committed_pointers: list[ShardPointerState] = field(default_factory=list)
    cache_epoch_after: int = 0
    commit_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "committed_count": len(self.committed_pointers),
            "cache_epoch_after": self.cache_epoch_after,
            "commit_digest": self.commit_digest,
            "pointers": [p.to_dict() for p in self.committed_pointers],
        }
