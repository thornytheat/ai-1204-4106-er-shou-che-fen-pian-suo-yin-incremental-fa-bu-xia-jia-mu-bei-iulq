"""Service facade for recording vehicle tombstones and vacuum-sweeping shard segments."""

from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from typing import Iterable

from car_listing_shard.attr_shard_builder.contracts import ShardGenerationManifest
from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    canonical_digest,
    read_json_file,
    write_json_atomic,
)
from car_listing_shard.tombstone_sweeper.contracts import (
    ShardVacuumOutcome,
    SweepBatchReport,
    TombstoneMarkRequest,
    TombstoneRecord,
)
from car_listing_shard.tombstone_sweeper.zombie_compactor import (
    compact_manifest_physically,
    compute_zombie_ratio,
    detect_zombie_vins_in_manifest,
)


class TombstoneSweeperService:
    """Manages logical delist tombstones and physical shard vacuum compaction."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db

    def _find_active_shards_holding_vin(self, vin: str) -> list[str]:
        conn = self.ledger_db.connect()
        try:
            rows = conn.execute(
                """
                SELECT p.shard_key, g.manifest_path
                FROM active_pointers p
                JOIN shard_generations g
                  ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                ORDER BY p.shard_key
                """
            ).fetchall()
        finally:
            conn.close()

        matched: list[str] = []
        for row in rows:
            manifest_data = read_json_file(Path(row["manifest_path"]))
            if vin in manifest_data.get("documents", {}):
                matched.append(str(row["shard_key"]))
        return matched

    def mark_tombstones(self, requests: Iterable[TombstoneMarkRequest]) -> list[TombstoneRecord]:
        """Write sold/delisted tombstones to SQLite WAL ledger and invalidate query cache."""
        now_ms = int(time.time() * 1000)
        batch_key = f"tbj-{uuid.uuid4().hex[:16]}"
        written: list[TombstoneRecord] = []
        with self.ledger_db.transaction(immediate=True) as conn:
            for req in requests:
                vin = req.vin.strip().upper()
                if not vin:
                    continue
                target_shards = [req.shard_key] if req.shard_key else self._find_active_shards_holding_vin(vin)
                if not target_shards:
                    target_shards = ["*"]
                for shard_key in target_shards:
                    conn.execute(
                        """
                        INSERT INTO tombstone_ledger (
                            vin, shard_key, reason, sold_at_ms, marked_at_ms, swept_generation_id, status
                        ) VALUES (?, ?, ?, ?, ?, NULL, 'active_tombstone')
                        ON CONFLICT(vin, shard_key) DO UPDATE SET
                            reason = excluded.reason,
                            sold_at_ms = excluded.sold_at_ms,
                            marked_at_ms = excluded.marked_at_ms,
                            swept_generation_id = NULL,
                            status = 'active_tombstone'
                        """,
                        (vin, shard_key, req.reason, int(req.sold_at_ms), now_ms),
                    )
                    record = TombstoneRecord(
                        vin=vin,
                        shard_key=shard_key,
                        reason=req.reason,
                        sold_at_ms=int(req.sold_at_ms),
                        marked_at_ms=now_ms,
                        swept_generation_id=None,
                        status="active_tombstone",
                    )
                    written.append(record)
                    # Append-only write journal gives rollback audits a monotonic watermark so
                    # concurrent delist bursts can be detected and fully covered before signing.
                    conn.execute(
                        """
                        INSERT INTO tombstone_write_journal (
                            batch_key, vin, shard_key, reason, sold_at_ms, marked_at_ms, created_at_ms
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            batch_key,
                            vin,
                            shard_key,
                            req.reason,
                            int(req.sold_at_ms),
                            now_ms,
                            now_ms,
                        ),
                    )
            if written:
                digest = canonical_digest([r.vin for r in written])[:16]
                self.ledger_db.bump_cache_epoch(
                    reason=f"tombstone_marked:{len(written)}",
                    policy_digest=f"tomb-{digest}",
                    conn=conn,
                )
        return written

    def load_tombstone_file(self, path: Path | str) -> list[TombstoneMarkRequest]:
        """Parse a JSONL file of sold/delisted vehicle events into TombstoneMarkRequests."""
        requests: list[TombstoneMarkRequest] = []
        with Path(path).open("r", encoding="utf-8") as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                item = json.loads(text)
                requests.append(
                    TombstoneMarkRequest(
                        vin=str(item["vin"]).strip().upper(),
                        reason=str(item.get("reason", "sold")),
                        sold_at_ms=int(item.get("sold_at_ms", int(time.time() * 1000))),
                        shard_key=item.get("shard_key"),
                    )
                )
        return requests

    def get_active_tombstone_vins(self, shard_key: str | None = None) -> set[str]:
        """Return VINs currently marked as active (unswept or globally tombstoned)."""
        conn = self.ledger_db.connect()
        try:
            if shard_key:
                rows = conn.execute(
                    """
                    SELECT vin FROM tombstone_ledger
                    WHERE status = 'active_tombstone' AND (shard_key = ? OR shard_key = '*')
                    """,
                    (shard_key,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT vin FROM tombstone_ledger WHERE status = 'active_tombstone'"
                ).fetchall()
            return {str(r["vin"]).upper() for r in rows}
        finally:
            conn.close()

    def list_tombstones(self, status: str | None = None) -> list[TombstoneRecord]:
        """List tombstone ledger records, optionally filtered by status."""
        conn = self.ledger_db.connect()
        try:
            if status:
                rows = conn.execute(
                    "SELECT * FROM tombstone_ledger WHERE status = ? ORDER BY marked_at_ms, vin",
                    (status,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM tombstone_ledger ORDER BY marked_at_ms, vin"
                ).fetchall()
            return [
                TombstoneRecord(
                    vin=str(r["vin"]),
                    shard_key=str(r["shard_key"]),
                    reason=str(r["reason"]),
                    sold_at_ms=int(r["sold_at_ms"]),
                    marked_at_ms=int(r["marked_at_ms"]),
                    swept_generation_id=r["swept_generation_id"],
                    status=str(r["status"]),
                )
                for r in rows
            ]
        finally:
            conn.close()

    def sweep_active_shards(
        self,
        shard_keys: Iterable[str] | None = None,
        min_zombie_ratio: float = 0.0,
        actor: str = "tombstone_sweeper",
    ) -> SweepBatchReport:
        """Physically vacuum all active tombstones out of active shards and advance pointers."""
        report = SweepBatchReport()
        now_ms = int(time.time() * 1000)

        with self.ledger_db.transaction(immediate=True) as conn:
            if shard_keys is not None:
                selected = sorted({s.strip() for s in shard_keys if s.strip()})
                placeholders = ",".join("?" for _ in selected)
                pointer_rows = conn.execute(
                    f"""
                    SELECT p.shard_key, p.generation_id, p.pointer_version, p.policy_tag, g.manifest_path
                    FROM active_pointers p
                    JOIN shard_generations g
                      ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                    WHERE p.shard_key IN ({placeholders})
                    ORDER BY p.shard_key
                    """,
                    selected,
                ).fetchall() if selected else []
            else:
                pointer_rows = conn.execute(
                    """
                    SELECT p.shard_key, p.generation_id, p.pointer_version, p.policy_tag, g.manifest_path
                    FROM active_pointers p
                    JOIN shard_generations g
                      ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                    ORDER BY p.shard_key
                    """
                ).fetchall()

            for row in pointer_rows:
                shard_key = str(row["shard_key"])
                cur_gen = str(row["generation_id"])
                cur_ver = int(row["pointer_version"])
                policy_tag = str(row["policy_tag"])

                tomb_rows = conn.execute(
                    """
                    SELECT vin FROM tombstone_ledger
                    WHERE status = 'active_tombstone' AND (shard_key = ? OR shard_key = '*')
                    """,
                    (shard_key,),
                ).fetchall()
                tomb_vins = {str(r["vin"]).upper() for r in tomb_rows}

                manifest = ShardGenerationManifest.from_dict(read_json_file(Path(row["manifest_path"])))
                zombies = detect_zombie_vins_in_manifest(manifest, tomb_vins)
                z_ratio = compute_zombie_ratio(len(manifest.documents), len(zombies))

                if not zombies or z_ratio < min_zombie_ratio:
                    report.skipped_clean_shards.append(shard_key)
                    continue

                new_gen = f"{cur_gen}_vac{cur_ver + 1}"
                compacted, purged = compact_manifest_physically(
                    source_manifest=manifest,
                    compacted_generation_id=new_gen,
                    purge_vins=set(zombies),
                )
                new_path = self.ledger_db.manifest_path_for(shard_key, new_gen)
                write_json_atomic(new_path, compacted.to_dict())

                conn.execute(
                    """
                    INSERT OR REPLACE INTO shard_generations (
                        shard_key, generation_id, batch_seq, region_bucket, price_band,
                        doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                    """,
                    (
                        shard_key,
                        new_gen,
                        compacted.batch_seq,
                        compacted.region_bucket,
                        compacted.price_band,
                        len(compacted.documents),
                        str(new_path),
                        compacted.manifest_checksum,
                        now_ms,
                    ),
                )

                next_ver = cur_ver + 1
                conn.execute(
                    """
                    UPDATE active_pointers
                    SET generation_id = ?, pointer_version = ?, manifest_checksum = ?,
                        updated_at_ms = ?, actor = ?, policy_tag = ?
                    WHERE shard_key = ? AND pointer_version = ?
                    """,
                    (
                        new_gen,
                        next_ver,
                        compacted.manifest_checksum,
                        now_ms,
                        actor,
                        policy_tag,
                        shard_key,
                        cur_ver,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO pointer_transitions (
                        shard_key, from_generation_id, to_generation_id, from_version, to_version,
                        action, actor, reason, ticket_id, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, 'vacuum_compact', ?, ?, NULL, ?)
                    """,
                    (
                        shard_key,
                        cur_gen,
                        new_gen,
                        cur_ver,
                        next_ver,
                        actor,
                        f"purged {len(purged)} sold/delisted vehicles",
                        now_ms,
                    ),
                )
                for vin in purged:
                    conn.execute(
                        """
                        UPDATE tombstone_ledger
                        SET status = 'swept', swept_generation_id = ?
                        WHERE vin = ? AND (shard_key = ? OR shard_key = '*')
                        """,
                        (new_gen, vin, shard_key),
                    )

                report.compacted_shards.append(
                    ShardVacuumOutcome(
                        shard_key=shard_key,
                        source_generation_id=cur_gen,
                        compacted_generation_id=new_gen,
                        docs_before=len(manifest.documents),
                        docs_after=len(compacted.documents),
                        purged_vins=tuple(purged),
                        zombie_ratio_before=z_ratio,
                        new_pointer_version=next_ver,
                        new_manifest_checksum=compacted.manifest_checksum,
                    )
                )
                report.total_zombies_purged += len(purged)

            if report.compacted_shards:
                digest = canonical_digest([o.new_manifest_checksum for o in report.compacted_shards])[:16]
                report.cache_epoch_after = self.ledger_db.bump_cache_epoch(
                    reason=f"vacuum_swept:{report.total_zombies_purged}",
                    policy_digest=f"vac-{digest}",
                    conn=conn,
                )
            else:
                report.cache_epoch_after = int(self.ledger_db.read_cache_state()["cache_epoch"])

        return report
