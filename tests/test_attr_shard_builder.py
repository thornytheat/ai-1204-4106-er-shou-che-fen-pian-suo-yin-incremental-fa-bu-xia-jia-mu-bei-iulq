"""Dedicated unit tests for M2 attr_shard_builder (includes TRAP-42)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, load_topology_config
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


def _make_record(
    vin: str,
    city: str = "beijing",
    region: str = "north",
    price_wan: float = 15.5,
    price_band: str = "midrange",
    brand: str = "volkswagen",
    series: str = "magotan",
    mileage_km: int = 30000,
    batch_seq: int = 1,
    highlights: tuple[str, ...] = ("one_owner",),
) -> ListingRecord:
    return ListingRecord(
        vin=vin,
        dealer_id="bj_4s_01",
        source_channel="official_4s",
        source_priority=300,
        city=city,
        region_bucket=region,
        price_band=price_band,
        mileage_tier="low",
        brand=brand,
        series=series,
        trim="luxury",
        model_year=2023,
        mileage_km=mileage_km,
        price_wan=price_wan,
        gearbox="dct",
        fuel_type="petrol",
        highlights=highlights,
        batch_seq=batch_seq,
        revision_seq=1,
        event_ts_ms=1764500000000,
        effective_from_ms=1764000000000,
        effective_until_ms=1770000000000,
    )


class TestAttrShardBuilder(unittest.TestCase):
    """Tests for M2 regional x price-band shard builder and leak-free IDF computation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_partitions_records_into_region_price_band_shards(self) -> None:
        r1 = _make_record("LSVAM4187N2100001", city="beijing", region="north", price_wan=15.0, price_band="midrange")
        r2 = _make_record("LBV5S3108M5100002", city="beijing", region="north", price_wan=28.0, price_band="premium")
        r3 = _make_record("LRW3E7FA7NC100005", city="shanghai", region="east", price_wan=19.0, price_band="midrange")

        res = self.builder.build_generation("gen_01", 1, [r1, r2, r3], carry_forward_active=False)
        self.assertEqual(set(res.built_shards.keys()), {"north__midrange", "north__premium", "east__midrange"})
        self.assertEqual(res.total_indexed_docs, 3)

    def test_trap42_no_future_batch_leakage_into_idf_or_numeric_stats(self) -> None:
        """TRAP-42: batch_seq > target_batch_seq must never influence gen1 IDF or price/mileage stats."""
        r1 = _make_record("LSVAM4187N2100001", brand="volkswagen", price_wan=15.0, mileage_km=30000, batch_seq=1)
        r2 = _make_record("LSVAM4187N2100002", brand="honda", price_wan=17.0, mileage_km=40000, batch_seq=1)
        future_r3 = _make_record(
            "LSVAM4187N2100099",
            brand="volkswagen",
            price_wan=21.5,
            mileage_km=5000,
            batch_seq=2,
            highlights=("future_only_token",),
        )

        clean_only = self.builder.build_generation("gen_clean", 1, [r1, r2], carry_forward_active=False)
        mixed_with_future = self.builder.build_generation(
            "gen_mixed", 1, [r1, r2, future_r3], carry_forward_active=False
        )

        self.assertEqual(mixed_with_future.future_batch_skipped_vins, ["LSVAM4187N2100099"])
        m_clean = clean_only.built_shards["north__midrange"]
        m_mixed = mixed_with_future.built_shards["north__midrange"]
        self.assertEqual(m_clean.term_idf, m_mixed.term_idf)
        self.assertEqual(m_clean.numeric_profile, m_mixed.numeric_profile)
        self.assertNotIn("future_only_token", m_mixed.term_idf)
        self.assertNotIn("LSVAM4187N2100099", m_mixed.documents)

    def test_idf_formula_matches_smoothed_snapshot_counts(self) -> None:
        r1 = _make_record("LSVAM4187N2100001", brand="toyota", series="camry", batch_seq=1)
        r2 = _make_record("LSVAM4187N2100002", brand="toyota", series="rav4", batch_seq=1)
        res = self.builder.build_generation("gen_idf", 1, [r1, r2], carry_forward_active=False)
        manifest = res.built_shards["north__midrange"]
        expected_common = round(math.log((2 + 1.0) / (2 + 1.0)) + 1.0, 6)
        expected_rare = round(math.log((2 + 1.0) / (1 + 1.0)) + 1.0, 6)
        self.assertEqual(manifest.term_idf["toyota"], expected_common)
        self.assertEqual(manifest.term_idf["camry"], expected_rare)

    def test_incremental_carry_forward_updates_existing_vin_and_applies_delist(self) -> None:
        r1 = _make_record("LSVAM4187N2100001", price_wan=16.0, batch_seq=1)
        r2 = _make_record("LSVAM4187N2100002", price_wan=14.0, batch_seq=1)
        g1 = self.builder.build_generation("gen_1", 1, [r1, r2], carry_forward_active=False)
        self.pointers.commit_build_result(g1)

        r1_updated = _make_record("LSVAM4187N2100001", price_wan=15.2, batch_seq=2)
        r3_new = _make_record("LSVAM4187N2100003", price_wan=18.5, batch_seq=2)
        g2 = self.builder.build_generation(
            "gen_2",
            2,
            [r1_updated, r3_new],
            delist_vins=["LSVAM4187N2100002"],
            carry_forward_active=True,
        )
        m2 = g2.built_shards["north__midrange"]
        self.assertEqual(set(m2.documents.keys()), {"LSVAM4187N2100001", "LSVAM4187N2100003"})
        self.assertEqual(m2.documents["LSVAM4187N2100001"].price_wan, 15.2)

    def test_manifest_persists_atomically_and_roundtrips_from_disk(self) -> None:
        r1 = _make_record("LSVAM4187N2100001", batch_seq=1)
        res = self.builder.build_generation("gen_disk", 1, [r1], carry_forward_active=False)
        path = res.manifest_paths["north__midrange"]
        loaded = self.builder.load_manifest(path)
        self.assertEqual(loaded.manifest_checksum, res.built_shards["north__midrange"].manifest_checksum)
        self.assertEqual(loaded.numeric_profile.doc_count, 1)

    def test_builds_from_parsed_sample_feed_without_errors(self) -> None:
        parser = VehicleFeedParserService(load_topology_config())
        sample_path = Path(__file__).resolve().parents[1] / "sample_data" / "national_listings_gen1.jsonl"
        parsed = parser.parse_feed_file(sample_path, evaluation_ts_ms=1765000000000)
        res = self.builder.build_generation("gen_sample", 1, parsed.accepted_records, carry_forward_active=False)
        self.assertGreaterEqual(len(res.built_shards), 6)
        self.assertEqual(res.total_indexed_docs, len(parsed.accepted_records))


if __name__ == "__main__":
    unittest.main()
