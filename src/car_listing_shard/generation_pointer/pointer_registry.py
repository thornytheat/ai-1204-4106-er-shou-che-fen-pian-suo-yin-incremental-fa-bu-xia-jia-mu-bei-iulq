"""Optimistic-lock pointer transition state machine on SQLite WAL."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path

from car_listing_shard.core.shard_ledger_db import (
    ShardIntegrityError,
    StalePointerVersionError,
)
from car_listing_shard.generation_pointer.contracts import (
    GenerationHistoryEntry,
    PointerCommitRequest,
    ShardPointerState,
)


def fetch_registered_generation(
    conn: sqlite3.Connection,
    shard_key: str,
    generation_id: str,
) -> sqlite3.Row:
    """Verify that the target shard generation exists on disk and in shard_generations."""
    row = conn.execute(
        """
        SELECT shard_key, generation_id, batch_seq, doc_count, manifest_path, manifest_checksum
        FROM shard_generations
        WHERE shard_key = ? AND generation_id = ?
        """,
        (shard_key, generation_id),
    ).fetchone()
    if row is None:
        raise ShardIntegrityError(
            f"Generation '{generation_id}' for shard '{shard_key}' is not registered"
        )
    if not Path(row["manifest_path"]).is_file():
        raise ShardIntegrityError(
            f"Manifest file missing on disk for {shard_key}@{generation_id}: {row['manifest_path']}"
        )
    return row


def apply_optimistic_pointer_commit(
    conn: sqlite3.Connection,
    request: PointerCommitRequest,
    now_ms: int | None = None,
) -> ShardPointerState:
    """Atomically advance one shard pointer using optimistic version concurrency control.

    Implements TRAP-26: compares `request.expected_version` against live `pointer_version`
    inside a SQLite `BEGIN IMMEDIATE` transaction. Stale writers are rejected with
    `StalePointerVersionError`, ensuring concurrent incremental builds cannot clobber each other.
    """
    ts = now_ms if now_ms is not None else int(time.time() * 1000)
    gen_row = fetch_registered_generation(conn, request.shard_key, request.generation_id)

    registered_checksum = str(gen_row["manifest_checksum"])
    if request.manifest_checksum and request.manifest_checksum != registered_checksum:
        raise ShardIntegrityError(
            f"Checksum mismatch on {request.shard_key}@{request.generation_id}: "
            f"request={request.manifest_checksum} != registered={registered_checksum}"
        )

    current = conn.execute(
        """
        SELECT shard_key, generation_id, pointer_version, manifest_checksum, updated_at_ms, actor, policy_tag
        FROM active_pointers
        WHERE shard_key = ?
        """,
        (request.shard_key,),
    ).fetchone()

    if current is None:
        if request.expected_version != 0:
            raise StalePointerVersionError(
                shard_key=request.shard_key,
                expected_version=request.expected_version,
                actual_version=0,
            )
        next_version = 1
        conn.execute(
            """
            INSERT INTO active_pointers (
                shard_key, generation_id, pointer_version, manifest_checksum,
                updated_at_ms, actor, policy_tag
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                request.shard_key,
                request.generation_id,
                next_version,
                registered_checksum,
                ts,
                request.actor,
                request.policy_tag,
            ),
        )
        from_gen = None
        from_ver = 0
    else:
        actual_version = int(current["pointer_version"])
        if actual_version != request.expected_version:
            raise StalePointerVersionError(
                shard_key=request.shard_key,
                expected_version=request.expected_version,
                actual_version=actual_version,
            )
        next_version = actual_version + 1
        cursor = conn.execute(
            """
            UPDATE active_pointers
            SET generation_id = ?, pointer_version = ?, manifest_checksum = ?,
                updated_at_ms = ?, actor = ?, policy_tag = ?
            WHERE shard_key = ? AND pointer_version = ?
            """,
            (
                request.generation_id,
                next_version,
                registered_checksum,
                ts,
                request.actor,
                request.policy_tag,
                request.shard_key,
                request.expected_version,
            ),
        )
        if cursor.rowcount != 1:
            raise StalePointerVersionError(
                shard_key=request.shard_key,
                expected_version=request.expected_version,
                actual_version=actual_version,
            )
        from_gen = str(current["generation_id"])
        from_ver = actual_version

    conn.execute(
        """
        INSERT INTO pointer_transitions (
            shard_key, from_generation_id, to_generation_id, from_version, to_version,
            action, actor, reason, ticket_id, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, 'publish', ?, ?, NULL, ?)
        """,
        (
            request.shard_key,
            from_gen,
            request.generation_id,
            from_ver,
            next_version,
            request.actor,
            request.reason,
            ts,
        ),
    )

    return ShardPointerState(
        shard_key=request.shard_key,
        generation_id=request.generation_id,
        pointer_version=next_version,
        manifest_checksum=registered_checksum,
        manifest_path=str(gen_row["manifest_path"]),
        batch_seq=int(gen_row["batch_seq"]),
        doc_count=int(gen_row["doc_count"]),
        updated_at_ms=ts,
        actor=request.actor,
        policy_tag=request.policy_tag,
    )


def query_pointer_history(
    conn: sqlite3.Connection,
    shard_key: str | None = None,
    limit: int = 100,
) -> list[GenerationHistoryEntry]:
    """Read append-only pointer transition history."""
    if shard_key:
        rows = conn.execute(
            """
            SELECT * FROM pointer_transitions
            WHERE shard_key = ?
            ORDER BY transition_id ASC
            LIMIT ?
            """,
            (shard_key, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            """
            SELECT * FROM pointer_transitions
            ORDER BY transition_id ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    return [
        GenerationHistoryEntry(
            transition_id=int(r["transition_id"]),
            shard_key=str(r["shard_key"]),
            from_generation_id=r["from_generation_id"],
            to_generation_id=str(r["to_generation_id"]),
            from_version=int(r["from_version"]),
            to_version=int(r["to_version"]),
            action=str(r["action"]),
            actor=str(r["actor"]),
            reason=str(r["reason"]),
            ticket_id=r["ticket_id"],
            created_at_ms=int(r["created_at_ms"]),
        )
        for r in rows
    ]
