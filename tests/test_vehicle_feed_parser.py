"""Dedicated unit tests for M1 vehicle_feed_parser (includes TRAP-19 and TRAP-23)."""

from __future__ import annotations

import unittest

from car_listing_shard.core.shard_ledger_db import load_topology_config
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService


def _make_raw_listing(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "vin": "LSVAM4187N2100001",
        "dealer_id": "bj_4s_01",
        "source_channel": "official_4s",
        "city": "beijing",
        "brand": "volkswagen",
        "series": "magotan",
        "trim": "330tsi_luxury",
        "model_year": 2022,
        "mileage_km": 32000,
        "price_wan": 15.8,
        "gearbox": "dct",
        "fuel_type": "petrol",
        "highlights": ["one_owner", "no_accident"],
        "batch_seq": 1,
        "revision_seq": 1,
        "event_ts_ms": 1764500100000,
        "effective_from_ms": 1764000000000,
        "effective_until_ms": 1770000000000,
        "action": "upsert",
    }
    base.update(overrides)
    return base


class TestVehicleFeedParser(unittest.TestCase):
    """Tests for M1 VIN parsing, conflict arbitration, and half-open validity intervals."""

    def setUp(self) -> None:
        self.service = VehicleFeedParserService(load_topology_config())
        self.eval_ts = 1765000000000

    def test_valid_listing_maps_region_price_band_and_mileage_tier(self) -> None:
        report = self.service.parse_rows([_make_raw_listing()], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(len(report.accepted_records), 1)
        self.assertEqual(len(report.rejected_rows), 0)
        rec = report.accepted_records[0]
        self.assertEqual(rec.region_bucket, "north")
        self.assertEqual(rec.price_band, "midrange")
        self.assertEqual(rec.mileage_tier, "low")

    def test_trap19_dealer_priority_beats_newer_low_tier_broker(self) -> None:
        """TRAP-19: certified_inspection must beat broker_agg even when broker has a newer timestamp."""
        broker_bait = _make_raw_listing(
            dealer_id="bj_broker_88",
            source_channel="broker_agg",
            price_wan=11.9,
            mileage_km=19000,
            revision_seq=9,
            event_ts_ms=1764999999000,
        )
        certified_truth = _make_raw_listing(
            dealer_id="bj_cert_haidian",
            source_channel="certified_inspection",
            price_wan=15.6,
            mileage_km=32500,
            revision_seq=2,
            event_ts_ms=1764900000000,
        )
        # Put broker second to prove arbitration is independent of arrival order
        report = self.service.parse_rows([certified_truth, broker_bait], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(len(report.accepted_records), 1)
        self.assertEqual(len(report.conflicts), 1)
        winner = report.accepted_records[0]
        self.assertEqual(winner.dealer_id, "bj_cert_haidian")
        self.assertEqual(winner.source_channel, "certified_inspection")
        self.assertEqual(winner.price_wan, 15.6)
        self.assertEqual(report.conflicts[0].winner_dealer_id, "bj_cert_haidian")
        self.assertIn("bj_broker_88:broker_agg", report.conflicts[0].superseded_dealers)

    def test_trap19_same_tier_tiebreaks_by_event_ts_and_revision(self) -> None:
        """TRAP-19: identical source channel resolves deterministically by event_ts_ms then revision_seq."""
        older = _make_raw_listing(dealer_id="bj_4s_a", price_wan=16.0, event_ts_ms=1764500000000, revision_seq=1)
        newer = _make_raw_listing(dealer_id="bj_4s_b", price_wan=15.3, event_ts_ms=1764600000000, revision_seq=2)
        report = self.service.parse_rows([newer, older], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(report.accepted_records[0].dealer_id, "bj_4s_b")
        self.assertEqual(report.accepted_records[0].price_wan, 15.3)

    def test_trap23_half_open_interval_excludes_exact_end_boundary(self) -> None:
        """TRAP-23: [start, end) excludes eval_ts == end so adjacent windows never duplicate a VIN."""
        shift_a = _make_raw_listing(
            dealer_id="sh_direct_1",
            city="shanghai",
            price_wan=24.0,
            effective_from_ms=1764000000000,
            effective_until_ms=self.eval_ts,
        )
        shift_b = _make_raw_listing(
            dealer_id="sh_4s_2",
            city="shanghai",
            price_wan=23.2,
            effective_from_ms=self.eval_ts,
            effective_until_ms=1771000000000,
        )
        report = self.service.parse_rows([shift_a, shift_b], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(report.expired_window_count, 1)
        self.assertEqual(len(report.conflicts), 0)
        self.assertEqual(len(report.accepted_records), 1)
        self.assertEqual(report.accepted_records[0].dealer_id, "sh_4s_2")
        self.assertEqual(report.accepted_records[0].price_wan, 23.2)

    def test_trap23_rejects_inverted_or_zero_width_validity_window(self) -> None:
        """TRAP-23: start >= end must be rejected as invalid_half_open_window."""
        zero_width = _make_raw_listing(effective_from_ms=self.eval_ts, effective_until_ms=self.eval_ts)
        inverted = _make_raw_listing(
            vin="LBV5S3108M5100002",
            effective_from_ms=self.eval_ts + 5000,
            effective_until_ms=self.eval_ts,
        )
        report = self.service.parse_rows([zero_width, inverted], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(len(report.accepted_records), 0)
        self.assertEqual(len(report.rejected_rows), 2)
        self.assertTrue(all(r.reason_code == "invalid_half_open_window" for r in report.rejected_rows))

    def test_rejects_invalid_vin_unmapped_city_and_routes_delist_action(self) -> None:
        bad_vin = _make_raw_listing(vin="SHORT_VIN")
        bad_city = _make_raw_listing(vin="LBV5S3108M5100002", city="unknown_city")
        delist_row = _make_raw_listing(
            vin="LGBH52E09N1100003",
            source_channel="certified_inspection",
            action="delist",
        )
        report = self.service.parse_rows([bad_vin, bad_city, delist_row], evaluation_ts_ms=self.eval_ts)
        self.assertEqual(len(report.accepted_records), 0)
        self.assertEqual(report.delist_vins, ["LGBH52E09N1100003"])
        reasons = {r.reason_code for r in report.rejected_rows}
        self.assertEqual(reasons, {"invalid_vin", "unmapped_city"})


if __name__ == "__main__":
    unittest.main()
