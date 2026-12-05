"""Dedicated unit tests for M6 facet_retriever (includes TRAP-50 and TRAP-43)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, load_topology_config
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


def _listing(
    vin: str,
    brand: str,
    series: str,
    price_wan: float,
    mileage_km: int,
    model_year: int = 2023,
    highlights: tuple[str, ...] = ("one_owner",),
) -> ListingRecord:
    band = "economy" if price_wan < 10.0 else ("midrange" if price_wan < 22.0 else "premium")
    return ListingRecord(
        vin=vin,
        dealer_id="gz_4s_01",
        source_channel="official_4s",
        source_priority=300,
        city="guangzhou",
        region_bucket="south",
        price_band=band,
        mileage_tier="low",
        brand=brand,
        series=series,
        trim="luxury",
        model_year=model_year,
        mileage_km=mileage_km,
        price_wan=price_wan,
        gearbox="auto",
        fuel_type="hybrid",
        highlights=highlights,
        batch_seq=1,
        revision_seq=1,
        event_ts_ms=1764500000000,
        effective_from_ms=1764000000000,
        effective_until_ms=1770000000000,
    )


class TestFacetRetriever(unittest.TestCase):
    """Tests for M6 heterogeneous rank fusion, live tombstone filtering, and safe empty metrics."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.retriever = FacetRetrieverService(self.ledger, self.topology)

        records = [
            _listing("LVGBE40K1N8100001", "toyota", "camry", 16.5, 22000, 2024, ("hybrid", "original_paint", "warranty")),
            _listing("LVGBE40K2N8100002", "toyota", "camry", 16.8, 95000, 2020, ("commuter",)),
            _listing("LVGBE40K3N8100003", "toyota", "corolla", 12.1, 18000, 2023, ("low_fuel",)),
            _listing("LVGBE40K4N8100004", "honda", "accord", 16.4, 21000, 2023, ("one_owner",)),
        ]
        built = self.builder.build_generation("gen_1", 1, records, carry_forward_active=False)
        self.pointers.commit_build_result(built)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_trap50_heterogeneous_rank_fusion_stays_unit_calibrated_and_bounded(self) -> None:
        """TRAP-50: text BM25 + mileage/price/age fusion uses calibrated RRF in [0, 1] without raw km dominance."""
        resp = self.retriever.search(
            FacetSearchQuery(
                text_query="toyota camry warranty",
                region_bucket="south",
                target_price_wan=16.5,
                target_mileage_km=20000,
                top_k=5,
            )
        )
        self.assertEqual(len(resp.hits), 3)
        top = resp.hits[0]
        self.assertEqual(top.vin, "LVGBE40K1N8100001")
        for hit in resp.hits:
            self.assertGreaterEqual(hit.fused_score, 0.0)
            self.assertLessEqual(hit.fused_score, 1.0)
            self.assertGreaterEqual(hit.price_proximity_score, 0.0)
            self.assertLessEqual(hit.price_proximity_score, 1.0)
            self.assertGreaterEqual(hit.mileage_proximity_score, 0.0)
            self.assertLessEqual(hit.mileage_proximity_score, 1.0)
            self.assertFalse(math.isnan(hit.fused_score))

    def test_trap50_numeric_proximity_breaks_ties_for_identical_text_relevance(self) -> None:
        """TRAP-50: among two identical toyota camry matches, closer mileage and newer year ranks higher."""
        resp = self.retriever.search(
            FacetSearchQuery(
                text_query="toyota camry",
                region_bucket="south",
                target_price_wan=16.6,
                target_mileage_km=20000,
                top_k=5,
            )
        )
        vins = [h.vin for h in resp.hits]
        self.assertLess(vins.index("LVGBE40K1N8100001"), vins.index("LVGBE40K2N8100002"))

    def test_trap43_zero_hit_query_returns_safe_empty_metrics_without_nan_or_division_error(self) -> None:
        """TRAP-43: zero-hit filter combination returns structured empty summary with None averages."""
        resp = self.retriever.search(
            FacetSearchQuery(
                text_query="ferrari roma",
                region_bucket="south",
                max_price_wan=9.0,
                top_k=5,
            )
        )
        self.assertEqual(len(resp.hits), 0)
        assert resp.eval_summary is not None
        self.assertTrue(resp.eval_summary.is_empty_result)
        self.assertEqual(resp.eval_summary.matched_count, 0)
        self.assertEqual(resp.eval_summary.coverage_ratio, 0.0)
        self.assertIsNone(resp.eval_summary.avg_price_wan)
        self.assertIsNone(resp.eval_summary.avg_mileage_km)
        self.assertIsNone(resp.eval_summary.top_fused_score)
        self.assertEqual(resp.eval_summary.empty_reason, "zero_matches_for_query_filters")

    def test_trap43_all_tombstoned_bucket_reports_tombstoned_empty_reason(self) -> None:
        """TRAP-43: when every matching car in a bucket is tombstoned, empty_reason reflects tombstones safely."""
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LVGBE40K4N8100004", reason="sold", sold_at_ms=1764990000000)]
        )
        resp = self.retriever.search(FacetSearchQuery(brand="honda", region_bucket="south", top_k=5))
        self.assertEqual(len(resp.hits), 0)
        assert resp.eval_summary is not None
        self.assertTrue(resp.eval_summary.is_empty_result)
        self.assertEqual(resp.eval_summary.tombstone_filtered_count, 1)
        self.assertEqual(resp.eval_summary.empty_reason, "all_candidate_listings_tombstoned_or_filtered")

    def test_live_tombstone_hides_sold_vehicle_before_vacuum_sweep(self) -> None:
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LVGBE40K1N8100001", reason="sold_retail", sold_at_ms=1764990000000)]
        )
        resp = self.retriever.search(FacetSearchQuery(text_query="toyota camry", region_bucket="south", top_k=5))
        self.assertNotIn("LVGBE40K1N8100001", [h.vin for h in resp.hits])
        self.assertIn("LVGBE40K2N8100002", [h.vin for h in resp.hits])

    def test_facets_and_hard_range_filters_aggregate_accurately(self) -> None:
        resp = self.retriever.search(
            FacetSearchQuery(region_bucket="south", max_mileage_km=30000, top_k=10)
        )
        self.assertEqual(len(resp.hits), 3)
        self.assertEqual(resp.facets["brand"], {"honda": 1, "toyota": 2})
        assert resp.eval_summary is not None
        self.assertFalse(resp.eval_summary.is_empty_result)
        self.assertGreater(resp.eval_summary.coverage_ratio, 0.0)


if __name__ == "__main__":
    unittest.main()
