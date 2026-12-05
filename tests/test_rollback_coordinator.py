"""Dedicated unit tests for M5 rollback_coordinator (includes TRAP-54)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import (
    RollbackTargetError,
    ShardLedgerDB,
    load_topology_config,
)
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


class TestRollbackCoordinator(unittest.TestCase):
    """Tests for M5 atomic multi-shard rollback and cache epoch invalidation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.rollback = RollbackCoordinatorService(self.ledger)
        self.retriever = FacetRetrieverService(self.ledger, self.topology)

        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        g1_recs = self.parser.parse_feed_file(
            sample_dir / "national_listings_gen1.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records
        g2_recs = self.parser.parse_feed_file(
            sample_dir / "national_listings_gen2.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records

        b1 = self.builder.build_generation("gen_1", 1, g1_recs, carry_forward_active=False)
        self.pointers.commit_build_result(b1, actor="setup")
        b2 = self.builder.build_generation("gen_2", 2, g2_recs, carry_forward_active=True)
        self.pointers.commit_build_result(b2, actor="setup")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_atomic_multi_shard_rollback_reverts_pointers_and_emits_ticket(self) -> None:
        ticket = self.rollback.rollback(
            target_generation_id="gen_1",
            shard_keys=["north__midrange", "east__premium"],
            actor="ops_lead",
            reason="pricing_anomaly",
        )
        self.assertTrue(ticket.ticket_id.startswith("rbk-"))
        self.assertEqual(len(ticket.reverted_shards), 2)
        self.assertGreater(ticket.cache_epoch_after, ticket.cache_epoch_before)

        north_ptr = self.pointers.get_pointer("north__midrange")
        east_ptr = self.pointers.get_pointer("east__premium")
        assert north_ptr is not None and east_ptr is not None
        self.assertEqual(north_ptr.generation_id, "gen_1")
        self.assertEqual(east_ptr.generation_id, "gen_1")
        self.assertEqual(north_ptr.pointer_version, 3)

    def test_trap54_rollback_immediately_invalidates_stale_query_cache(self) -> None:
        """TRAP-54: cached query results from gen_2 must be evicted immediately after rollback to gen_1."""
        q = FacetSearchQuery(text_query="tesla modely", region_bucket="east", top_k=5)
        first = self.retriever.search(q)
        second = self.retriever.search(q)
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)
        self.assertIn("LRW3E7FA9NC200017", [h.vin for h in second.hits])

        ticket = self.rollback.rollback(
            target_generation_id="gen_1",
            shard_keys=["east__premium"],
            actor="ops_lead",
            reason="evict_bad_gen2",
        )
        third = self.retriever.search(q)
        self.assertFalse(third.cache_hit)
        self.assertEqual(third.cache_epoch, ticket.cache_epoch_after)
        self.assertNotIn("LRW3E7FA9NC200017", [h.vin for h in third.hits])
        self.assertGreaterEqual(self.retriever.cache_stats()["total_evictions"], 1)

    def test_trap54_policy_change_bumps_epoch_and_invalidates_cache(self) -> None:
        """TRAP-54: serving policy update must bump cache_epoch and prevent stale cached responses."""
        q = FacetSearchQuery(text_query="toyota", region_bucket="south", top_k=5)
        self.retriever.search(q)
        warm = self.retriever.search(q)
        self.assertTrue(warm.cache_hit)

        state = self.rollback.update_serving_policy({"boost_certified": True}, reason="policy_rollout")
        after = self.retriever.search(q)
        self.assertFalse(after.cache_hit)
        self.assertEqual(after.cache_epoch, state.cache_epoch)
        self.assertEqual(after.policy_digest, state.policy_digest)

    def test_rollback_is_all_or_nothing_when_any_target_manifest_is_corrupted(self) -> None:
        # Corrupt gen_1 manifest for east__premium on disk
        corrupt_path = self.ledger.manifest_path_for("east__premium", "gen_1")
        data = json.loads(corrupt_path.read_text(encoding="utf-8"))
        data["documents"] = {}
        corrupt_path.write_text(json.dumps(data), encoding="utf-8")

        with self.assertRaises(RollbackTargetError):
            self.rollback.rollback(
                target_generation_id="gen_1",
                shard_keys=["north__midrange", "east__premium"],
            )
        # north__midrange must NOT have been reverted partially
        north_ptr = self.pointers.get_pointer("north__midrange")
        assert north_ptr is not None
        self.assertEqual(north_ptr.generation_id, "gen_2")

    def test_rollback_reactivates_swept_tombstone_so_sold_car_never_resurrects(self) -> None:
        # Mark a gen_1 vehicle sold, sweep it, then roll back east__midrange to gen_1
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LRW3E7FA7NC100005", reason="sold", sold_at_ms=1764990000000)]
        )
        self.sweeper.sweep_active_shards(shard_keys=["east__midrange"])
        self.assertNotIn("LRW3E7FA7NC100005", self.sweeper.get_active_tombstone_vins("east__midrange"))

        ticket = self.rollback.rollback(target_generation_id="gen_1", shard_keys=["east__midrange"])
        self.assertIn("LRW3E7FA7NC100005", ticket.reverted_shards[0].reactivated_tombstone_vins)
        self.assertIn("LRW3E7FA7NC100005", self.sweeper.get_active_tombstone_vins("east__midrange"))

        # Retriever must still filter out the sold car immediately after rollback
        resp = self.retriever.search(FacetSearchQuery(text_query="tesla", region_bucket="east", top_k=10))
        self.assertNotIn("LRW3E7FA7NC100005", [h.vin for h in resp.hits])

    def test_preview_rollback_impact_reports_candidates_without_mutating_state(self) -> None:
        preview = self.rollback.preview_rollback_impact(shard_keys=["north__midrange"])
        self.assertEqual(preview["impacted_shard_count"], 1)
        shard_info = preview["shards"][0]
        self.assertEqual(shard_info["current_generation_id"], "gen_2")
        self.assertEqual(shard_info["target_generation_id"], "gen_1")
        self.assertTrue(shard_info["target_available"])
        self.assertEqual(self.pointers.get_pointer("north__midrange").generation_id, "gen_2")


if __name__ == "__main__":
    unittest.main()
