"""End-to-end integration tests covering full pipeline, CLI modes, and HTTP dispatch API."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from car_listing_shard.api import ShardApiContext, dispatch_call
from car_listing_shard.cli import run_degraded_scenario, run_demo_scenario


class TestEndToEndShards(unittest.TestCase):
    """End-to-end verification across all 7 modules, CLI subcommands, and HTTP API dispatcher."""

    def test_cli_demo_scenario_passes_zero_zombie_final_audit(self) -> None:
        result = run_demo_scenario()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["gen2_publish"]["future_batch_skipped_vins"], ["LFV3A23C8N3300099"])
        self.assertGreaterEqual(result["tombstone_and_sweep"]["zombies_purged"], 4)
        self.assertTrue(result["tombstone_and_sweep"]["audit_passed_after_sweep"])
        self.assertTrue(result["final_audit"]["passed"])
        self.assertEqual(result["final_audit"]["total_physical_zombies"], 0)
        self.assertGreater(
            result["search_comparison"]["cache_epoch_after_rollback"],
            result["search_comparison"]["cache_epoch_before"],
        )

    def test_cli_degraded_scenario_verifies_traps_and_diagnostics(self) -> None:
        result = run_degraded_scenario()
        self.assertEqual(result["status"], "ok")
        diag = result["dirty_feed_diagnostics"]
        self.assertEqual(diag["conflict_count"], 1)
        self.assertGreaterEqual(diag["rejected_count"], 4)
        self.assertEqual(diag["expired_window_count"], 1)
        self.assertTrue(result["optimistic_lock_guard"]["stale_commit_rejected"])
        self.assertTrue(result["cache_invalidation_guard"]["warm_cache_hit"])
        self.assertFalse(result["cache_invalidation_guard"]["post_policy_cache_hit"])
        self.assertTrue(result["zero_hit_safe_eval"]["is_empty_result"])
        self.assertIsNone(result["zero_hit_safe_eval"]["avg_price_wan"])

    def test_http_api_full_lifecycle_publish_delist_sweep_rollback_audit(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        g1_rows = [json.loads(line) for line in (sample_dir / "national_listings_gen1.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
        g2_rows = [json.loads(line) for line in (sample_dir / "national_listings_gen2.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]

        with tempfile.TemporaryDirectory() as tmpdir:
            ctx = ShardApiContext(Path(tmpdir))

            code, health = dispatch_call("GET", "/healthz", None, None, ctx)
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, routes = dispatch_call("GET", "/routes", None, None, ctx)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(routes["routes"]), 8)

            # Publish gen1
            code, pub1 = dispatch_call(
                "POST",
                "/api/publish",
                {"generation_id": "api_gen1", "batch_seq": 1, "evaluation_ts_ms": 1765000000000, "records": g1_rows},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(pub1["build"]["total_indexed_docs"], 16)

            # Publish gen2
            code, pub2 = dispatch_call(
                "POST",
                "/api/publish",
                {"generation_id": "api_gen2", "batch_seq": 2, "evaluation_ts_ms": 1765000000000, "records": g2_rows},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(pub2["build"]["future_batch_skipped_vins"], ["LFV3A23C8N3300099"])

            # Delist one car and verify search hides it immediately
            code, delist_resp = dispatch_call(
                "POST",
                "/api/delist",
                {"items": [{"vin": "LBV5S3108M5100002", "reason": "sold_api", "sold_at_ms": 1765000100000}]},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(delist_resp["marked_count"], 1)

            code, search_resp = dispatch_call(
                "POST",
                "/api/search",
                {"text_query": "bmw", "region_bucket": "north", "top_k": 5},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertNotIn("LBV5S3108M5100002", [h["vin"] for h in search_resp["hits"]])

            # Vacuum sweep removes zombie physically
            code, sweep_resp = dispatch_call("POST", "/api/sweep", {}, None, ctx)
            self.assertEqual(code, 200)
            self.assertEqual(sweep_resp["total_zombies_purged"], 1)

            # Roll back north__midrange to api_gen1
            code, rb_resp = dispatch_call(
                "POST",
                "/api/rollback",
                {"target_generation_id": "api_gen1", "shard_keys": ["north__midrange"], "reason": "api_drill"},
                None,
                ctx,
            )
            self.assertEqual(code, 200)
            self.assertEqual(rb_resp["reverted_shard_count"], 1)

            # Audit passes with 0 physical zombies
            code, audit_resp = dispatch_call("GET", "/api/audit", None, None, ctx)
            self.assertEqual(code, 200)
            self.assertTrue(audit_resp["passed"])
            self.assertEqual(audit_resp["total_physical_zombies"], 0)

    def test_http_api_returns_409_conflict_on_stale_expected_version(self) -> None:
        sample_dir = Path(__file__).resolve().parents[1] / "sample_data"
        g1_rows = [json.loads(line) for line in (sample_dir / "national_listings_gen1.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]

        with tempfile.TemporaryDirectory() as tmpdir:
            ctx = ShardApiContext(Path(tmpdir))
            code, _ = dispatch_call(
                "POST",
                "/api/publish",
                {"generation_id": "g1", "batch_seq": 1, "evaluation_ts_ms": 1765000000000, "records": g1_rows},
                None,
                ctx,
            )
            self.assertEqual(code, 200)

            code, conflict = dispatch_call(
                "POST",
                "/api/publish",
                {
                    "generation_id": "g1_retry",
                    "batch_seq": 1,
                    "evaluation_ts_ms": 1765000000000,
                    "records": g1_rows[:2],
                    "expected_versions": {"north__midrange": 0, "north__premium": 0},
                },
                None,
                ctx,
            )
            self.assertEqual(code, 409)
            self.assertEqual(conflict["error"], "stale_pointer_version")

    def test_http_api_handles_zero_hit_search_and_unknown_route(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            ctx = ShardApiContext(Path(tmpdir))
            code, empty_resp = dispatch_call("GET", "/api/search", None, {"q": ["bugatti"]}, ctx)
            self.assertEqual(code, 200)
            self.assertTrue(empty_resp["eval_summary"]["is_empty_result"])

            code_404, not_found = dispatch_call("GET", "/api/nonexistent", None, None, ctx)
            self.assertEqual(code_404, 404)
            self.assertIn("error", not_found)


if __name__ == "__main__":
    unittest.main()
