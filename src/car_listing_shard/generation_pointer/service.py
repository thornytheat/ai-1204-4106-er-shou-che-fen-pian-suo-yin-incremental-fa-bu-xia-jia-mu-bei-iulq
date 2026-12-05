"""Service facade for reading and committing shard generation pointers."""

from __future__ import annotations

import time
from typing import Iterable

from car_listing_shard.attr_shard_builder.contracts import ShardBuildResult
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, canonical_digest
from car_listing_shard.generation_pointer.contracts import (
    BatchCommitResult,
    GenerationHistoryEntry,
    PointerCommitRequest,
    ShardPointerState,
)
from car_listing_shard.generation_pointer.pointer_registry import (
    apply_optimistic_pointer_commit,
    query_pointer_history,
)


class GenerationPointerService:
    """Provides atomic multi-shard pointer commits and live pointer queries."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db

    def get_pointer(self, shard_key: str) -> ShardPointerState | None:
        """Fetch live pointer metadata for one shard."""
        conn = self.ledger_db.connect()
        try:
            row = conn.execute(
                """
                SELECT p.shard_key, p.generation_id, p.pointer_version, p.manifest_checksum,
                       p.updated_at_ms, p.actor, p.policy_tag,
                       g.manifest_path, g.batch_seq, g.doc_count
                FROM active_pointers p
                JOIN shard_generations g
                  ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                WHERE p.shard_key = ?
                """,
                (shard_key,),
            ).fetchone()
            if row is None:
                return None
            return ShardPointerState(
                shard_key=str(row["shard_key"]),
                generation_id=str(row["generation_id"]),
                pointer_version=int(row["pointer_version"]),
                manifest_checksum=str(row["manifest_checksum"]),
                manifest_path=str(row["manifest_path"]),
                batch_seq=int(row["batch_seq"]),
                doc_count=int(row["doc_count"]),
                updated_at_ms=int(row["updated_at_ms"]),
                actor=str(row["actor"]),
                policy_tag=str(row["policy_tag"]),
            )
        finally:
            conn.close()

    def list_active_pointers(self) -> list[ShardPointerState]:
        """Return all active shard generation pointers sorted by shard_key."""
        conn = self.ledger_db.connect()
        try:
            rows = conn.execute(
                """
                SELECT p.shard_key, p.generation_id, p.pointer_version, p.manifest_checksum,
                       p.updated_at_ms, p.actor, p.policy_tag,
                       g.manifest_path, g.batch_seq, g.doc_count
                FROM active_pointers p
                JOIN shard_generations g
                  ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                ORDER BY p.shard_key ASC
                """
            ).fetchall()
            return [
                ShardPointerState(
                    shard_key=str(r["shard_key"]),
                    generation_id=str(r["generation_id"]),
                    pointer_version=int(r["pointer_version"]),
                    manifest_checksum=str(r["manifest_checksum"]),
                    manifest_path=str(r["manifest_path"]),
                    batch_seq=int(r["batch_seq"]),
                    doc_count=int(r["doc_count"]),
                    updated_at_ms=int(r["updated_at_ms"]),
                    actor=str(r["actor"]),
                    policy_tag=str(r["policy_tag"]),
                )
                for r in rows
            ]
        finally:
            conn.close()

    def snapshot_expected_versions(self, shard_keys: Iterable[str]) -> dict[str, int]:
        """Read current pointer versions (0 if absent) to prepare optimistic commits."""
        active = {p.shard_key: p.pointer_version for p in self.list_active_pointers()}
        return {key: active.get(key, 0) for key in shard_keys}

    def commit_pointers(self, requests: Iterable[PointerCommitRequest]) -> BatchCommitResult:
        """Atomically commit a batch of shard pointers; rolls back all if any version is stale."""
        req_list = sorted(requests, key=lambda r: r.shard_key)
        now_ms = int(time.time() * 1000)
        committed: list[ShardPointerState] = []

        with self.ledger_db.transaction(immediate=True) as conn:
            for req in req_list:
                state = apply_optimistic_pointer_commit(conn, req, now_ms=now_ms)
                committed.append(state)
            digest = canonical_digest(
                [(s.shard_key, s.generation_id, s.pointer_version, s.manifest_checksum) for s in committed]
            )
            policy_digest = f"pub-{digest[:16]}"
            cache_epoch = self.ledger_db.bump_cache_epoch(
                reason=f"pointer_commit:{len(committed)}",
                policy_digest=policy_digest,
                conn=conn,
            )

        return BatchCommitResult(
            committed_pointers=committed,
            cache_epoch_after=cache_epoch,
            commit_digest=digest,
        )

    def commit_build_result(
        self,
        build_result: ShardBuildResult,
        expected_versions: dict[str, int] | None = None,
        actor: str = "release_pipeline",
        policy_tag: str = "standard",
        reason: str = "incremental_publish",
    ) -> BatchCommitResult:
        """Convenience facade to commit all shards produced by an AttrShardBuilder build."""
        versions = (
            expected_versions
            if expected_versions is not None
            else self.snapshot_expected_versions(build_result.built_shards.keys())
        )
        requests = [
            PointerCommitRequest(
                shard_key=shard_key,
                generation_id=manifest.generation_id,
                expected_version=int(versions.get(shard_key, 0)),
                manifest_checksum=manifest.manifest_checksum,
                actor=actor,
                policy_tag=policy_tag,
                reason=reason,
            )
            for shard_key, manifest in sorted(build_result.built_shards.items())
        ]
        return self.commit_pointers(requests)

    def list_history(self, shard_key: str | None = None, limit: int = 100) -> list[GenerationHistoryEntry]:
        """Inspect pointer transition lineage from SQLite WAL."""
        conn = self.ledger_db.connect()
        try:
            return query_pointer_history(conn, shard_key=shard_key, limit=limit)
        finally:
            conn.close()
