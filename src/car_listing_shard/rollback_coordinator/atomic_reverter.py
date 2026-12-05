"""Atomic multi-shard pointer rollback, checksum verification, and cache epoch invalidation."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

from car_listing_shard.core.shard_ledger_db import (
    RollbackTargetError,
    ShardLedgerDB,
    canonical_digest,
    read_json_file,
)
from car_listing_shard.rollback_coordinator.contracts import (
    RollbackPlan,
    RollbackTicket,
    ShardRevertDetail,
)


def verify_manifest_on_disk(manifest_path: str, expected_checksum: str) -> dict[str, Any]:
    """Read target generation manifest and verify canonical checksum before rollback."""
    path = Path(manifest_path)
    if not path.is_file():
        raise RollbackTargetError(f"Rollback target manifest missing on disk: {manifest_path}")
    payload = read_json_file(path)
    checksum_body = {
        "shard_key": payload["shard_key"],
        "generation_id": payload["generation_id"],
        "batch_seq": int(payload["batch_seq"]),
        "documents": payload.get("documents", {}),
        "term_idf": payload.get("term_idf", {}),
        "tombstoned_vins": list(payload.get("tombstoned_vins", [])),
    }
    actual_checksum = canonical_digest(checksum_body)
    if actual_checksum != expected_checksum or payload.get("manifest_checksum") != expected_checksum:
        raise RollbackTargetError(
            f"Manifest checksum corrupted for {payload.get('shard_key')}@{payload.get('generation_id')}"
        )
    return payload


def resolve_previous_generation(
    conn: sqlite3.Connection,
    shard_key: str,
    current_generation_id: str,
) -> str:
    """Find the most recent distinct historical generation for a shard from pointer_transitions."""
    row = conn.execute(
        """
        SELECT from_generation_id
        FROM pointer_transitions
        WHERE shard_key = ?
          AND to_generation_id = ?
          AND from_generation_id IS NOT NULL
          AND from_generation_id != ?
        ORDER BY transition_id DESC
        LIMIT 1
        """,
        (shard_key, current_generation_id, current_generation_id),
    ).fetchone()
    if row is not None and row["from_generation_id"]:
        return str(row["from_generation_id"])

    fallback = conn.execute(
        """
        SELECT generation_id
        FROM shard_generations
        WHERE shard_key = ? AND generation_id != ?
        ORDER BY created_at_ms DESC
        LIMIT 1
        """,
        (shard_key, current_generation_id),
    ).fetchone()
    if fallback is None:
        raise RollbackTargetError(
            f"No historical generation available to roll back shard '{shard_key}'"
        )
    return str(fallback["generation_id"])


def execute_atomic_rollback(
    ledger_db: ShardLedgerDB,
    plan: RollbackPlan,
) -> RollbackTicket:
    """Atomically revert shard pointers, guard sold VIN tombstones, and invalidate caches.

    Implements TRAP-54: every rollback commits both pointer changes and a monotonic
    `cache_control.cache_epoch` increment inside the exact same SQLite transaction so
    `facet_retriever` immediately invalidates stale query/facet caches.
    """
    now_ms = int(time.time() * 1000)
    with ledger_db.transaction(immediate=True) as conn:
        cache_row = conn.execute(
            "SELECT cache_epoch FROM cache_control WHERE scope_key = 'global'"
        ).fetchone()
        epoch_before = int(cache_row["cache_epoch"]) if cache_row else 1

        if plan.shard_keys:
            placeholders = ",".join("?" for _ in plan.shard_keys)
            active_rows = conn.execute(
                f"""
                SELECT shard_key, generation_id, pointer_version
                FROM active_pointers
                WHERE shard_key IN ({placeholders})
                ORDER BY shard_key ASC
                """,
                list(plan.shard_keys),
            ).fetchall()
            found_keys = {str(r["shard_key"]) for r in active_rows}
            missing = sorted(set(plan.shard_keys) - found_keys)
            if missing:
                raise RollbackTargetError(f"Unknown active shard keys for rollback: {missing}")
        else:
            active_rows = conn.execute(
                """
                SELECT shard_key, generation_id, pointer_version
                FROM active_pointers
                ORDER BY shard_key ASC
                """
            ).fetchall()

        if not active_rows:
            raise RollbackTargetError("No active shards exist to roll back")

        # Phase 1: pre-validate ALL targets before mutating any row (all-or-nothing)
        validated_targets: list[tuple[str, str, int, str, str, dict[str, Any]]] = []
        for row in active_rows:
            shard_key = str(row["shard_key"])
            cur_gen = str(row["generation_id"])
            cur_ver = int(row["pointer_version"])
            target_gen = (
                plan.target_generation_id
                if plan.target_generation_id
                else resolve_previous_generation(conn, shard_key, cur_gen)
            )
            gen_row = conn.execute(
                """
                SELECT manifest_path, manifest_checksum
                FROM shard_generations
                WHERE shard_key = ? AND generation_id = ?
                """,
                (shard_key, target_gen),
            ).fetchone()
            if gen_row is None:
                raise RollbackTargetError(
                    f"Target generation '{target_gen}' not registered for shard '{shard_key}'"
                )
            manifest_payload = verify_manifest_on_disk(
                str(gen_row["manifest_path"]),
                str(gen_row["manifest_checksum"]),
            )
            validated_targets.append(
                (shard_key, cur_gen, cur_ver, target_gen, str(gen_row["manifest_checksum"]), manifest_payload)
            )

        ticket_seed = {
            "executed_at_ms": now_ms,
            "actor": plan.actor,
            "reason": plan.reason,
            "targets": [(s, cg, tg, chk) for s, cg, _, tg, chk, _ in validated_targets],
        }
        ticket_checksum = canonical_digest(ticket_seed)
        ticket_id = f"rbk-{ticket_checksum[:12]}"

        # Phase 2: apply atomic pointer switches & reactivate swept tombstones if present in older gen
        reverted_details: list[ShardRevertDetail] = []
        for shard_key, cur_gen, cur_ver, target_gen, target_chk, manifest_payload in validated_targets:
            next_ver = cur_ver + 1
            conn.execute(
                """
                UPDATE active_pointers
                SET generation_id = ?, pointer_version = ?, manifest_checksum = ?,
                    updated_at_ms = ?, actor = ?, policy_tag = ?
                WHERE shard_key = ? AND pointer_version = ?
                """,
                (
                    target_gen,
                    next_ver,
                    target_chk,
                    now_ms,
                    plan.actor,
                    plan.policy_tag,
                    shard_key,
                    cur_ver,
                ),
            )
            conn.execute(
                """
                INSERT INTO pointer_transitions (
                    shard_key, from_generation_id, to_generation_id, from_version, to_version,
                    action, actor, reason, ticket_id, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, 'rollback', ?, ?, ?, ?)
                """,
                (
                    shard_key,
                    cur_gen,
                    target_gen,
                    cur_ver,
                    next_ver,
                    plan.actor,
                    plan.reason,
                    ticket_id,
                    now_ms,
                ),
            )

            # Prevent resurrection of previously sold vehicles when reverting to an older manifest
            target_doc_vins = set(manifest_payload.get("documents", {}).keys())
            swept_rows = conn.execute(
                """
                SELECT vin FROM tombstone_ledger
                WHERE status = 'swept' AND (shard_key = ? OR shard_key = '*')
                """,
                (shard_key,),
            ).fetchall()
            reactivated: list[str] = []
            for srow in swept_rows:
                vin = str(srow["vin"]).upper()
                if vin in target_doc_vins:
                    conn.execute(
                        """
                        UPDATE tombstone_ledger
                        SET status = 'active_tombstone', swept_generation_id = NULL
                        WHERE vin = ? AND (shard_key = ? OR shard_key = '*')
                        """,
                        (vin, shard_key),
                    )
                    reactivated.append(vin)

            reverted_details.append(
                ShardRevertDetail(
                    shard_key=shard_key,
                    from_generation_id=cur_gen,
                    to_generation_id=target_gen,
                    from_version=cur_ver,
                    to_version=next_ver,
                    target_manifest_checksum=target_chk,
                    reactivated_tombstone_vins=tuple(sorted(reactivated)),
                )
            )

        policy_digest = f"rbk-{ticket_checksum[:16]}"
        epoch_after = ledger_db.bump_cache_epoch(
            reason=f"rollback:{ticket_id}",
            policy_digest=policy_digest,
            conn=conn,
        )

    return RollbackTicket(
        ticket_id=ticket_id,
        executed_at_ms=now_ms,
        actor=plan.actor,
        reason=plan.reason,
        cache_epoch_before=epoch_before,
        cache_epoch_after=epoch_after,
        policy_digest=policy_digest,
        ticket_checksum=ticket_checksum,
        reverted_shards=reverted_details,
    )
