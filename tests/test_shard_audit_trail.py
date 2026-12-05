"""Dedicated unit tests for M7 shard_audit_trail."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, load_topology_config
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


class TestShardAuditTrail(unittest.TestCase):
    """Tests for M7 cross-module integrity auditing, zombie detection, and SQLite audit ledger."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.rollback = RollbackCoordinatorService(self.ledger)
        self.auditor = ShardAuditTrailService(self.ledger)

        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        g1 = self.parser.parse_feed_file(
            sample_dir / "national_listings_gen1.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records
        b1 = self.builder.build_generation("gen_1", 1, g1, carry_forward_active=False)
        self.pointers.commit_build_result(b1)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_clean_published_shards_pass_audit_with_zero_zombies(self) -> None:
        report = self.auditor.run_audit(persist=True)
        self.assertTrue(report.passed)
        self.assertEqual(report.total_physical_zombies, 0)
        self.assertEqual(report.mismatch_count, 0)
        self.assertGreaterEqual(report.active_shard_count, 6)
        self.assertEqual(report.total_live_docs, 16)

    def test_unswept_tombstone_is_flagged_as_physical_zombie_until_vacuumed(self) -> None:
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LBV5S3108M5100002", reason="sold", sold_at_ms=1764990000000)]
        )
        before_sweep = self.auditor.run_audit(persist=True)
        self.assertFalse(before_sweep.passed)
        self.assertEqual(before_sweep.total_physical_zombies, 1)
        self.assertTrue(any(f.code == "unswept_zombie_listings" for f in before_sweep.findings))

        self.sweeper.sweep_active_shards()
        after_sweep = self.auditor.run_audit(persist=True)
        self.assertTrue(after_sweep.passed)
        self.assertEqual(after_sweep.total_physical_zombies, 0)
        self.assertEqual(after_sweep.total_live_docs, 15)

    def test_tampered_manifest_on_disk_fails_checksum_audit(self) -> None:
        ptr = self.pointers.get_pointer("north__midrange")
        assert ptr is not None
        manifest_path = Path(ptr.manifest_path)
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        payload["term_idf"]["tampered_token"] = 9.99
        manifest_path.write_text(json.dumps(payload), encoding="utf-8")

        report = self.auditor.run_audit(persist=True)
        self.assertFalse(report.passed)
        self.assertGreaterEqual(report.mismatch_count, 1)
        self.assertTrue(any(f.code == "manifest_checksum_mismatch" for f in report.findings))

    def test_audit_records_persist_in_sqlite_wal_and_are_queryable(self) -> None:
        r1 = self.auditor.run_audit(persist=True)
        records = self.auditor.list_audit_records(limit=10)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["audit_id"], r1.audit_id)
        self.assertTrue(records[0]["passed"])
        self.assertEqual(records[0]["checksum"], r1.report_checksum)

    def test_audit_tracks_rollback_transitions_after_multi_shard_rollback(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        g2 = self.parser.parse_feed_file(
            sample_dir / "national_listings_gen2.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records
        b2 = self.builder.build_generation("gen_2", 2, g2, carry_forward_active=True)
        self.pointers.commit_build_result(b2)
        self.rollback.rollback(target_generation_id="gen_1", shard_keys=["north__midrange"])

        report = self.auditor.run_audit(persist=True)
        self.assertTrue(report.passed)
        self.assertEqual(report.rollback_transition_count, 1)

    def test_empty_ledger_fails_passed_gate_with_no_active_shards_warning(self) -> None:
        with tempfile.TemporaryDirectory() as empty_dir:
            empty_auditor = ShardAuditTrailService(ShardLedgerDB(Path(empty_dir)))
            report = empty_auditor.run_audit(persist=False)
            self.assertFalse(report.passed)
            self.assertEqual(report.active_shard_count, 0)
            self.assertTrue(any(f.code == "no_active_shards" for f in report.findings))


if __name__ == "__main__":
    unittest.main()
