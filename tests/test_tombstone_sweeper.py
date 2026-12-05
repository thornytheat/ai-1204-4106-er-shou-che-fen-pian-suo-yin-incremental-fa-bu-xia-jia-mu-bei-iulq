"""Dedicated unit tests for M3 tombstone_sweeper."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, load_topology_config
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


class TestTombstoneSweeper(unittest.TestCase):
    """Tests for M3 tombstone ledger writes, zombie detection, and physical vacuum compaction."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)

        sample = Path(__file__).resolve().parents[1] / "sample_data" / "national_listings_gen1.jsonl"
        parsed = self.parser.parse_feed_file(sample, evaluation_ts_ms=1765000000000)
        built = self.builder.build_generation("gen_01", 1, parsed.accepted_records, carry_forward_active=False)
        self.pointers.commit_build_result(built)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_mark_tombstone_auto_resolves_shard_and_bumps_cache_epoch(self) -> None:
        epoch_before = self.ledger.read_cache_state()["cache_epoch"]
        written = self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LBV5S3108M5100002", reason="sold_retail", sold_at_ms=1764990000000)]
        )
        epoch_after = self.ledger.read_cache_state()["cache_epoch"]
        self.assertEqual(len(written), 1)
        self.assertEqual(written[0].shard_key, "north__premium")
        self.assertEqual(written[0].status, "active_tombstone")
        self.assertGreater(epoch_after, epoch_before)

    def test_sweep_physically_excises_zombies_and_advances_pointer(self) -> None:
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LBV5S3108M5100002", reason="sold_retail", sold_at_ms=1764990000000)]
        )
        ptr_before = self.pointers.get_pointer("north__premium")
        assert ptr_before is not None
        report = self.sweeper.sweep_active_shards(shard_keys=["north__premium"])

        self.assertEqual(report.total_zombies_purged, 1)
        self.assertEqual(len(report.compacted_shards), 1)
        outcome = report.compacted_shards[0]
        self.assertEqual(outcome.purged_vins, ("LBV5S3108M5100002",))
        self.assertEqual(outcome.docs_after, outcome.docs_before - 1)

        ptr_after = self.pointers.get_pointer("north__premium")
        assert ptr_after is not None
        self.assertEqual(ptr_after.pointer_version, ptr_before.pointer_version + 1)
        loaded = self.builder.load_manifest(ptr_after.manifest_path)
        self.assertNotIn("LBV5S3108M5100002", loaded.documents)
        self.assertNotIn("bmw", loaded.facet_counts["brand"])

    def test_swept_tombstone_transitions_status_to_swept(self) -> None:
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LRW3E7FA7NC100005", reason="sold_online", sold_at_ms=1764990100000)]
        )
        self.sweeper.sweep_active_shards(shard_keys=["east__midrange"])
        active_remaining = self.sweeper.get_active_tombstone_vins("east__midrange")
        self.assertNotIn("LRW3E7FA7NC100005", active_remaining)
        swept = self.sweeper.list_tombstones(status="swept")
        self.assertTrue(any(t.vin == "LRW3E7FA7NC100005" and t.swept_generation_id for t in swept))

    def test_min_zombie_ratio_skips_shards_below_threshold(self) -> None:
        # north__premium has 2 listings -> 1 zombie = 0.50 ratio
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LBV5S3108M5100002", reason="sold", sold_at_ms=1764990000000)]
        )
        report = self.sweeper.sweep_active_shards(shard_keys=["north__premium"], min_zombie_ratio=0.75)
        self.assertEqual(report.total_zombies_purged, 0)
        self.assertIn("north__premium", report.skipped_clean_shards)

    def test_sweep_clean_shards_is_idempotent_noop(self) -> None:
        report = self.sweeper.sweep_active_shards()
        self.assertEqual(report.total_zombies_purged, 0)
        self.assertEqual(len(report.compacted_shards), 0)
        self.assertGreaterEqual(len(report.skipped_clean_shards), 6)

    def test_load_tombstone_jsonl_and_sweep_all_impacted_shards(self) -> None:
        tomb_path = Path(__file__).resolve().parents[1] / "sample_data" / "sold_delist_tombstones.jsonl"
        reqs = self.sweeper.load_tombstone_file(tomb_path)
        self.sweeper.mark_tombstones(reqs)
        report = self.sweeper.sweep_active_shards()
        self.assertEqual(report.total_zombies_purged, len(reqs))
        self.assertEqual(len(self.sweeper.get_active_tombstone_vins()), 0)


if __name__ == "__main__":
    unittest.main()
