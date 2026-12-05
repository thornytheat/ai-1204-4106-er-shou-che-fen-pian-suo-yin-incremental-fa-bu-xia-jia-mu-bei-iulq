"""M4: SQLite WAL shard generation pointer registry with optimistic version locking."""

from car_listing_shard.generation_pointer.contracts import (
    BatchCommitResult,
    GenerationHistoryEntry,
    PointerCommitRequest,
    ShardPointerState,
)
from car_listing_shard.generation_pointer.service import GenerationPointerService

__all__ = [
    "BatchCommitResult",
    "GenerationHistoryEntry",
    "GenerationPointerService",
    "PointerCommitRequest",
    "ShardPointerState",
]
