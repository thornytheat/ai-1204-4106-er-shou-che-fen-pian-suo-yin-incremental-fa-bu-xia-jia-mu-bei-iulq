"""Dedicated unit tests for M4 generation_pointer (includes TRAP-26)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import (
    ShardIntegrityError,
    ShardLedgerDB,
    StalePointerVersionError,
    load_topology_config,
)
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


class TestGenerationPointer(unittest.TestCase):
    """Tests for M4 SQLite WAL generation pointers and optimistic version locking."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)

        gen1_path = Path(__file__).resolve().parents[1] / "sample_data" / "national_listings_gen1.jsonl"
        gen2_path = Path(__file__).resolve().parents[1] / "sample_data" / "national_listings_gen2.jsonl"
        self.gen1_records = self.parser.parse_feed_file(gen1_path, evaluation_ts_ms=1765000000000).accepted_records
        self.gen2_records = self.parser.parse_feed_file(gen2_path, evaluation_ts_ms=1765000000000).accepted_records

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_initial_commit_sets_version_one_and_records_transition(self) -> None:
        built = self.builder.build_generation("gen_1", 1, self.gen1_records, carry_forward_active=False)
        res = self.pointers.commit_build_result(built, actor="release_bot")
        self.assertEqual(len(res.committed_pointers), len(built.built_shards))
        ptr = self.pointers.get_pointer("north__midrange")
        assert ptr is not None
        self.assertEqual(ptr.pointer_version, 1)
        self.assertEqual(ptr.generation_id, "gen_1")
        history = self.pointers.list_history("north__midrange")
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0].from_version, 0)
        self.assertEqual(history[0].to_version, 1)

    def test_trap26_optimistic_lock_rejects_stale_expected_version(self) -> None:
        """TRAP-26: concurrent writer with stale expected_version must fail with StalePointerVersionError."""
        b1 = self.builder.build_generation("gen_1", 1, self.gen1_records, carry_forward_active=False)
        self.pointers.commit_build_result(b1)

        b2 = self.builder.build_generation("gen_2", 2, self.gen2_records, carry_forward_active=True)
        # Worker A snapshots version=1 and succeeds -> advances to version=2
        self.pointers.commit_pointers(
            [
                PointerCommitRequest(
                    shard_key="north__midrange",
                    generation_id="gen_2",
                    expected_version=1,
                    manifest_checksum=b2.built_shards["north__midrange"].manifest_checksum,
                    actor="worker_a",
                )
            ]
        )

        # Worker B tries to commit using stale expected_version=1 -> must be rejected
        with self.assertRaises(StalePointerVersionError) as ctx:
            self.pointers.commit_pointers(
                [
                    PointerCommitRequest(
                        shard_key="north__midrange",
                        generation_id="gen_1",
                        expected_version=1,
                        manifest_checksum=b1.built_shards["north__midrange"].manifest_checksum,
                        actor="worker_b",
                    )
                ]
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)
        live = self.pointers.get_pointer("north__midrange")
        assert live is not None
        self.assertEqual(live.generation_id, "gen_2")

    def test_trap26_batch_commit_rolls_back_all_shards_when_one_is_stale(self) -> None:
        """TRAP-26: multi-shard commit is all-or-nothing if any shard fails optimistic version check."""
        b1 = self.builder.build_generation("gen_1", 1, self.gen1_records, carry_forward_active=False)
        self.pointers.commit_build_result(b1)
        b2 = self.builder.build_generation("gen_2", 2, self.gen2_records, carry_forward_active=True)

        req_ok = PointerCommitRequest(
            shard_key="east__midrange",
            generation_id="gen_2",
            expected_version=1,
            manifest_checksum=b2.built_shards["east__midrange"].manifest_checksum,
        )
        req_stale = PointerCommitRequest(
            shard_key="north__midrange",
            generation_id="gen_2",
            expected_version=0,  # stale! actual is 1
            manifest_checksum=b2.built_shards["north__midrange"].manifest_checksum,
        )
        with self.assertRaises(StalePointerVersionError):
            self.pointers.commit_pointers([req_ok, req_stale])

        # east__midrange must remain at gen_1 / version 1 due to SQLite transaction rollback
        east_ptr = self.pointers.get_pointer("east__midrange")
        assert east_ptr is not None
        self.assertEqual(east_ptr.generation_id, "gen_1")
        self.assertEqual(east_ptr.pointer_version, 1)

    def test_rejects_commit_with_mismatched_manifest_checksum(self) -> None:
        b1 = self.builder.build_generation("gen_1", 1, self.gen1_records, carry_forward_active=False)
        bad_req = PointerCommitRequest(
            shard_key="north__midrange",
            generation_id="gen_1",
            expected_version=0,
            manifest_checksum="0000000000000000deadbeef",
        )
        with self.assertRaises(ShardIntegrityError):
            self.pointers.commit_pointers([bad_req])

    def test_rejects_commit_for_unregistered_generation(self) -> None:
        bad_req = PointerCommitRequest(
            shard_key="north__midrange",
            generation_id="gen_nonexistent",
            expected_version=0,
            manifest_checksum="abc",
        )
        with self.assertRaises(ShardIntegrityError):
            self.pointers.commit_pointers([bad_req])

    def test_snapshot_expected_versions_reports_zero_for_unseen_shards(self) -> None:
        b1 = self.builder.build_generation("gen_1", 1, self.gen1_records, carry_forward_active=False)
        self.pointers.commit_build_result(b1)
        versions = self.pointers.snapshot_expected_versions(["north__midrange", "west__luxury"])
        self.assertEqual(versions["north__midrange"], 1)
        self.assertEqual(versions["west__luxury"], 0)


if __name__ == "__main__":
    unittest.main()
