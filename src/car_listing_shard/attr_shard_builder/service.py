"""Service facade for building and persisting attribute shard generations."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Iterable

from car_listing_shard.attr_shard_builder.contracts import (
    ShardBuildResult,
    ShardDocument,
    ShardGenerationManifest,
)
from car_listing_shard.attr_shard_builder.shard_idf_indexer import (
    assemble_shard_manifest,
    partition_records_without_future_leakage,
)
from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    read_json_file,
    write_json_atomic,
)
from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord


class AttrShardBuilderService:
    """Builds regional x price-band shard snapshots and writes atomic manifests + SQLite metadata."""

    def __init__(self, ledger_db: ShardLedgerDB) -> None:
        self.ledger_db = ledger_db

    def load_manifest(self, manifest_path: Path | str) -> ShardGenerationManifest:
        """Load a persisted shard generation manifest from disk."""
        raw = read_json_file(Path(manifest_path))
        return ShardGenerationManifest.from_dict(raw)

    def _load_active_manifest_for_shard(self, shard_key: str) -> ShardGenerationManifest | None:
        conn = self.ledger_db.connect()
        try:
            row = conn.execute(
                """
                SELECT g.manifest_path
                FROM active_pointers p
                JOIN shard_generations g
                  ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                WHERE p.shard_key = ?
                """,
                (shard_key,),
            ).fetchone()
            if row is None:
                return None
            return self.load_manifest(row["manifest_path"])
        finally:
            conn.close()

    def build_generation(
        self,
        generation_id: str,
        target_batch_seq: int,
        records: Iterable[ListingRecord],
        delist_vins: Iterable[str] = (),
        carry_forward_active: bool = True,
    ) -> ShardBuildResult:
        """Build shard manifests for all impacted shards at `target_batch_seq` without future leakage."""
        grouped, future_skipped = partition_records_without_future_leakage(records, target_batch_seq)
        delist_set = {v.strip().upper() for v in delist_vins if v.strip()}
        result = ShardBuildResult(
            generation_id=generation_id,
            target_batch_seq=target_batch_seq,
            future_batch_skipped_vins=future_skipped,
        )

        now_ms = int(time.time() * 1000)
        with self.ledger_db.transaction(immediate=True) as conn:
            for shard_key in sorted(grouped):
                incoming_docs = grouped[shard_key]
                region_bucket, price_band = shard_key.split("__", 1)
                merged_docs: dict[str, ShardDocument] = {}

                if carry_forward_active:
                    prior = self._load_active_manifest_for_shard(shard_key)
                    if prior is not None:
                        for vin, old_doc in prior.documents.items():
                            if vin not in delist_set and old_doc.batch_seq <= target_batch_seq:
                                merged_docs[vin] = old_doc

                for doc in incoming_docs:
                    if doc.vin not in delist_set:
                        merged_docs[doc.vin] = doc

                manifest = assemble_shard_manifest(
                    shard_key=shard_key,
                    generation_id=generation_id,
                    batch_seq=target_batch_seq,
                    region_bucket=region_bucket,
                    price_band=price_band,
                    documents=merged_docs,
                    tombstoned_vins=(),
                )
                manifest_path = self.ledger_db.manifest_path_for(shard_key, generation_id)
                write_json_atomic(manifest_path, manifest.to_dict())

                conn.execute(
                    """
                    INSERT OR REPLACE INTO shard_generations (
                        shard_key, generation_id, batch_seq, region_bucket, price_band,
                        doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        shard_key,
                        generation_id,
                        target_batch_seq,
                        region_bucket,
                        price_band,
                        len(manifest.documents),
                        len(manifest.tombstoned_vins),
                        str(manifest_path),
                        manifest.manifest_checksum,
                        now_ms,
                    ),
                )
                result.built_shards[shard_key] = manifest
                result.manifest_paths[shard_key] = str(manifest_path)
                result.total_indexed_docs += len(manifest.documents)

        return result
