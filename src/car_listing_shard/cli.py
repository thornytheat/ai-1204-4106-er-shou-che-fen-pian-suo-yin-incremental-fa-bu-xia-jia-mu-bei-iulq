"""Command-line interface for national used-car listing shard operations."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import (
    PROJECT_ROOT,
    ShardLedgerDB,
    StalePointerVersionError,
    load_topology_config,
    read_json_file,
)
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

SAMPLE_DIR = PROJECT_ROOT / "sample_data"


def run_demo_scenario(data_dir: Path | None = None) -> dict[str, Any]:
    """Execute full publish -> incremental -> delist -> sweep -> search -> rollback -> audit flow."""
    temp_ctx = tempfile.TemporaryDirectory(prefix="car_shard_demo_") if data_dir is None else None
    work_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(data_dir)
    try:
        topology = load_topology_config()
        drill = read_json_file(SAMPLE_DIR / "rollback_drill_plan.json")
        eval_ts = int(drill["evaluation_ts_ms"])

        ledger = ShardLedgerDB(work_dir)
        parser = VehicleFeedParserService(topology)
        builder = AttrShardBuilderService(ledger)
        pointer = GenerationPointerService(ledger)
        sweeper = TombstoneSweeperService(ledger)
        rollback = RollbackCoordinatorService(ledger)
        retriever = FacetRetrieverService(ledger, topology)
        auditor = ShardAuditTrailService(ledger)

        # Step 1: Parse and publish gen1
        gen1_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=eval_ts)
        gen1_build = builder.build_generation(
            generation_id=str(drill["gen1_id"]),
            target_batch_seq=1,
            records=gen1_parse.accepted_records,
            delist_vins=gen1_parse.delist_vins,
            carry_forward_active=False,
        )
        gen1_commit = pointer.commit_build_result(gen1_build, actor="demo_cli", reason="gen1_initial_publish")

        # Step 2: Incremental gen2 publish (strictly isolating batch_seq=3 future listing)
        gen2_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen2.jsonl", evaluation_ts_ms=eval_ts)
        gen2_build = builder.build_generation(
            generation_id=str(drill["gen2_id"]),
            target_batch_seq=2,
            records=gen2_parse.accepted_records,
            delist_vins=gen2_parse.delist_vins,
            carry_forward_active=True,
        )
        gen2_commit = pointer.commit_build_result(gen2_build, actor="demo_cli", reason="gen2_incremental_publish")

        # Step 3: Warm query cache then mark sold tombstones & vacuum sweep
        pre_sweep_query = FacetSearchQuery(
            text_query="tesla battery",
            region_bucket="east",
            target_price_wan=22.0,
            target_mileage_km=12000,
            top_k=5,
        )
        search_before_delist = retriever.search(pre_sweep_query)
        tomb_reqs = sweeper.load_tombstone_file(SAMPLE_DIR / "sold_delist_tombstones.jsonl")
        marked = sweeper.mark_tombstones(tomb_reqs)
        sweep_report = sweeper.sweep_active_shards(actor="demo_cli")
        search_after_sweep = retriever.search(pre_sweep_query)

        # Step 4: Audit zero-zombie state after vacuum sweep
        audit_after_sweep = auditor.run_audit(persist=True)

        # Step 5: Execute atomic multi-shard rollback on target shards and verify cache invalidation
        rb_ticket = rollback.rollback(
            target_generation_id=str(drill["rollback_target_generation"]),
            shard_keys=list(drill["rollback_shards"]),
            actor="demo_cli",
            reason="scheduled_rollback_drill",
            order_id="demo-rollback-drill-20261204",
        )
        search_after_rollback = retriever.search(pre_sweep_query)
        # Re-sweep if rollback re-exposed a sold vehicle so final audit is cleanly verified
        post_rb_sweep = sweeper.sweep_active_shards(actor="demo_cli_post_rb")
        final_audit = auditor.run_audit(persist=True)

        # Step 6: Issue the adjudicated, idempotent audit certificate for the rollback order
        rollback_audit_cert = auditor.issue_rollback_audit(
            order_id="demo-rollback-drill-20261204",
            ticket_id=rb_ticket.ticket_id,
            mode="auto",
        )
        rollback_audit_retry = auditor.issue_rollback_audit(
            order_id="demo-rollback-drill-20261204",
        )

        return {
            "mode": "demo",
            "status": "ok" if final_audit.passed else "audit_failed",
            "gen1_publish": {
                "generation_id": gen1_build.generation_id,
                "shard_count": len(gen1_build.built_shards),
                "indexed_docs": gen1_build.total_indexed_docs,
                "committed_pointers": len(gen1_commit.committed_pointers),
            },
            "gen2_publish": {
                "generation_id": gen2_build.generation_id,
                "shard_count": len(gen2_build.built_shards),
                "future_batch_skipped_vins": gen2_build.future_batch_skipped_vins,
                "cache_epoch": gen2_commit.cache_epoch_after,
            },
            "tombstone_and_sweep": {
                "tombstones_marked": len(marked),
                "zombies_purged": sweep_report.total_zombies_purged,
                "compacted_shards": [s.shard_key for s in sweep_report.compacted_shards],
                "audit_passed_after_sweep": audit_after_sweep.passed,
            },
            "search_comparison": {
                "hits_before_delist": [h.vin for h in search_before_delist.hits],
                "hits_after_sweep": [h.vin for h in search_after_sweep.hits],
                "hits_after_rollback": [h.vin for h in search_after_rollback.hits],
                "cache_epoch_before": search_before_delist.cache_epoch,
                "cache_epoch_after_rollback": search_after_rollback.cache_epoch,
            },
            "rollback_ticket": rb_ticket.to_dict(),
            "post_rollback_sweep_purged": post_rb_sweep.total_zombies_purged,
            "final_audit": {
                "audit_id": final_audit.audit_id,
                "passed": final_audit.passed,
                "active_shard_count": final_audit.active_shard_count,
                "total_live_docs": final_audit.total_live_docs,
                "total_physical_zombies": final_audit.total_physical_zombies,
                "mismatch_count": final_audit.mismatch_count,
                "rollback_transition_count": final_audit.rollback_transition_count,
                "report_checksum": final_audit.report_checksum,
            },
            "rollback_audit": {
                "certificate_id": rollback_audit_cert.certificate_id,
                "order_id": rollback_audit_cert.order_id,
                "ticket_id": rollback_audit_cert.ticket_id,
                "caliber": rollback_audit_cert.caliber,
                "verdict": rollback_audit_cert.adjudication.verdict,
                "represents_final_state": rollback_audit_cert.adjudication.represents_final_state,
                "basis_codes": list(rollback_audit_cert.adjudication.basis_codes),
                "binding_count": len(rollback_audit_cert.version_bindings),
                "tombstone_record_count": len(rollback_audit_cert.tombstone_records),
                "passed": rollback_audit_cert.passed,
                "report_checksum": rollback_audit_cert.report_checksum,
                "retry_replayed": rollback_audit_retry.replayed,
                "retry_same_certificate": rollback_audit_retry.certificate_id == rollback_audit_cert.certificate_id,
            },
        }
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


def run_degraded_scenario(data_dir: Path | None = None) -> dict[str, Any]:
    """Exercise dirty feeds, dealer conflict rules, boundary windows, stale locks, and zero-hit filters."""
    temp_ctx = tempfile.TemporaryDirectory(prefix="car_shard_degraded_") if data_dir is None else None
    work_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(data_dir)
    try:
        topology = load_topology_config()
        drill = read_json_file(SAMPLE_DIR / "rollback_drill_plan.json")
        eval_ts = int(drill["evaluation_ts_ms"])

        ledger = ShardLedgerDB(work_dir)
        parser = VehicleFeedParserService(topology)
        builder = AttrShardBuilderService(ledger)
        pointer = GenerationPointerService(ledger)
        rollback = RollbackCoordinatorService(ledger)
        retriever = FacetRetrieverService(ledger, topology)

        # 1. Dirty dealer feed with conflicts (TRAP-19), boundary windows (TRAP-23), bad rows
        dirty_report = parser.parse_feed_file(
            SAMPLE_DIR / "degraded_dealer_deltas.jsonl",
            evaluation_ts_ms=eval_ts,
        )

        # 2. Publish gen1 then simulate stale optimistic lock rejection (TRAP-26)
        gen1_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=eval_ts)
        gen1_build = builder.build_generation("gen_deg_01", 1, gen1_parse.accepted_records, carry_forward_active=False)
        pointer.commit_build_result(gen1_build, actor="degraded_cli", reason="baseline")

        # Advance north__midrange once, then attempt stale commit with expected_version=0
        gen2_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen2.jsonl", evaluation_ts_ms=eval_ts)
        gen2_build = builder.build_generation("gen_deg_02", 2, gen2_parse.accepted_records, carry_forward_active=True)
        stale_rejected = False
        stale_error_msg = ""
        target_shard = "north__midrange"
        stale_req = PointerCommitRequest(
            shard_key=target_shard,
            generation_id="gen_deg_02",
            expected_version=0,
            manifest_checksum=gen2_build.built_shards[target_shard].manifest_checksum,
            actor="stale_worker",
            reason="simulated_stale_commit",
        )
        try:
            pointer.commit_pointers([stale_req])
        except StalePointerVersionError as exc:
            stale_rejected = True
            stale_error_msg = str(exc)

        # 3. Policy update invalidates query cache (TRAP-54)
        warm_query = FacetSearchQuery(text_query="toyota", region_bucket="south", top_k=5)
        first_search = retriever.search(warm_query)
        second_search_cached = retriever.search(warm_query)
        policy_state = rollback.update_serving_policy({"price_weight_override": 0.35}, reason="degraded_policy_shift")
        third_search_recomputed = retriever.search(warm_query)

        # 4. Zero-hit / empty-bucket safe search evaluation (TRAP-43)
        zero_hit_query = FacetSearchQuery(
            text_query="ferrari v12",
            region_bucket="west",
            price_band="economy",
            max_price_wan=5.0,
            top_k=5,
        )
        zero_hit_resp = retriever.search(zero_hit_query)

        return {
            "mode": "degraded",
            "status": "ok",
            "dirty_feed_diagnostics": {
                "total_input_rows": dirty_report.total_input_rows,
                "accepted_count": len(dirty_report.accepted_records),
                "conflict_count": len(dirty_report.conflicts),
                "rejected_count": len(dirty_report.rejected_rows),
                "expired_window_count": dirty_report.expired_window_count,
                "conflicts": [c.to_dict() for c in dirty_report.conflicts],
                "rejected_reasons": [r.reason_code for r in dirty_report.rejected_rows],
            },
            "future_batch_isolation": {
                "target_batch_seq": gen2_build.target_batch_seq,
                "future_batch_skipped_vins": gen2_build.future_batch_skipped_vins,
            },
            "optimistic_lock_guard": {
                "stale_commit_rejected": stale_rejected,
                "error_detail": stale_error_msg,
            },
            "cache_invalidation_guard": {
                "initial_cache_hit": first_search.cache_hit,
                "warm_cache_hit": second_search_cached.cache_hit,
                "post_policy_cache_hit": third_search_recomputed.cache_hit,
                "epoch_after_policy": policy_state.cache_epoch,
                "cache_stats": retriever.cache_stats(),
            },
            "zero_hit_safe_eval": zero_hit_resp.eval_summary.to_dict() if zero_hit_resp.eval_summary else {},
        }
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


def build_arg_parser() -> argparse.ArgumentParser:
    """Construct argparse CLI definition for car_listing_shard."""
    parser = argparse.ArgumentParser(
        prog="car-listing-shard",
        description="Used-car national attribute shard incremental publish, tombstone sweeper, and rollback CLI.",
    )
    parser.add_argument("--data-dir", type=str, default=None, help="Directory for SQLite WAL ledger and manifests.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", help="Run full normal publish -> delist -> sweep -> rollback -> audit demo.")
    subparsers.add_parser("degraded", help="Run degraded/dirty feed, lock conflict, and zero-hit diagnostics.")

    pub = subparsers.add_parser("publish", help="Parse a JSONL listing feed, build shards, and commit pointers.")
    pub.add_argument("--feed", required=True, help="Path to JSONL listing delta feed.")
    pub.add_argument("--generation-id", required=True, help="Target generation ID to build and commit.")
    pub.add_argument("--batch-seq", type=int, required=True, help="Point-in-time batch sequence ceiling.")
    pub.add_argument("--eval-ts-ms", type=int, default=None, help="Evaluation timestamp in epoch milliseconds.")
    pub.add_argument("--actor", type=str, default="cli_publisher", help="Operator identity for audit trail.")

    delist = subparsers.add_parser("delist", help="Write sold/delisted vehicle tombstones into SQLite WAL.")
    delist.add_argument("--vin", action="append", default=[], help="Vehicle VIN to mark sold/delisted.")
    delist.add_argument("--file", type=str, default=None, help="Optional JSONL file of tombstone events.")
    delist.add_argument("--reason", type=str, default="sold", help="Delist reason tag.")

    sweep = subparsers.add_parser("sweep", help="Physically vacuum active tombstones out of shard manifests.")
    sweep.add_argument("--shard-key", action="append", default=None, help="Optional shard key filter.")
    sweep.add_argument("--min-zombie-ratio", type=float, default=0.0, help="Minimum zombie ratio threshold.")

    rb = subparsers.add_parser("rollback", help="Atomically roll back active shards to a prior generation.")
    rb.add_argument("--target-generation", type=str, default=None, help="Target generation ID (default: previous).")
    rb.add_argument("--shard-key", action="append", default=None, help="Optional shard keys to roll back.")
    rb.add_argument("--reason", type=str, default="cli_rollback", help="Audit reason recorded on rollback ticket.")
    rb.add_argument("--order-id", type=str, default=None, help="Stable rollback order id for idempotent retry.")

    audit_rb = subparsers.add_parser(
        "audit-rollback",
        aliases=["rollback-audit"],
        help="Issue the adjudicated idempotent audit certificate for a rollback order/ticket.",
    )
    audit_rb.add_argument("--order-id", type=str, default=None, help="Stable rollback order id (idempotency key).")
    audit_rb.add_argument("--ticket-id", type=str, default=None, help="Rollback ticket id (rbk-...); defaults to latest.")
    audit_rb.add_argument(
        "--mode",
        choices=["auto", "quiesce", "snapshot"],
        default="auto",
        help="Concurrency adjudication policy: wait for tombstone quiescence (auto/quiesce) or pin start snapshot.",
    )
    audit_rb.add_argument("--settle-ms", type=float, default=25.0, help="Quiescence settle window in ms.")
    audit_rb.add_argument("--poll-interval-ms", type=float, default=5.0, help="Watermark poll interval in ms.")
    audit_rb.add_argument("--max-wait-ms", type=float, default=10000.0, help="Maximum wait for writes to settle.")

    srch = subparsers.add_parser("search", help="Run faceted hybrid search over active shards.")
    srch.add_argument("--query", type=str, default="", help="Free-text keyword query.")
    srch.add_argument("--region", type=str, default=None, help="Region bucket (north/east/south/west).")
    srch.add_argument("--price-band", type=str, default=None, help="Price band (economy/midrange/premium/luxury).")
    srch.add_argument("--brand", type=str, default=None, help="Brand filter.")
    srch.add_argument("--target-price", type=float, default=None, help="Target price in 10k CNY.")
    srch.add_argument("--target-mileage", type=int, default=None, help="Target odometer in km.")
    srch.add_argument("--top-k", type=int, default=10, help="Maximum hits to return.")

    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint printing structured JSON output."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        output = run_demo_scenario(Path(args.data_dir) if args.data_dir else None)
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    if args.command == "degraded":
        output = run_degraded_scenario(Path(args.data_dir) if args.data_dir else None)
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    data_dir = Path(args.data_dir) if args.data_dir else Path("./runtime_data")
    ledger = ShardLedgerDB(data_dir)
    topology = load_topology_config()

    if args.command == "publish":
        feed_svc = VehicleFeedParserService(topology)
        builder_svc = AttrShardBuilderService(ledger)
        pointer_svc = GenerationPointerService(ledger)
        parsed = feed_svc.parse_feed_file(args.feed, evaluation_ts_ms=args.eval_ts_ms)
        built = builder_svc.build_generation(
            generation_id=args.generation_id,
            target_batch_seq=args.batch_seq,
            records=parsed.accepted_records,
            delist_vins=parsed.delist_vins,
        )
        committed = pointer_svc.commit_build_result(built, actor=args.actor)
        output = {"parse": parsed.to_dict(), "build": built.to_dict(), "commit": committed.to_dict()}
    elif args.command == "delist":
        sweeper_svc = TombstoneSweeperService(ledger)
        reqs: list[TombstoneMarkRequest] = []
        if args.file:
            reqs.extend(sweeper_svc.load_tombstone_file(args.file))
        now_ms = int(time.time() * 1000)
        for vin in args.vin:
            reqs.append(TombstoneMarkRequest(vin=vin, reason=args.reason, sold_at_ms=now_ms))
        written = sweeper_svc.mark_tombstones(reqs)
        output = {"marked_count": len(written), "tombstones": [r.to_dict() for r in written]}
    elif args.command == "sweep":
        sweeper_svc = TombstoneSweeperService(ledger)
        report = sweeper_svc.sweep_active_shards(
            shard_keys=args.shard_key,
            min_zombie_ratio=args.min_zombie_ratio,
        )
        output = report.to_dict()
    elif args.command == "rollback":
        rb_svc = RollbackCoordinatorService(ledger)
        ticket = rb_svc.rollback(
            target_generation_id=args.target_generation,
            shard_keys=args.shard_key,
            reason=args.reason,
            order_id=args.order_id,
        )
        output = ticket.to_dict()
    elif args.command in {"audit-rollback", "rollback-audit"}:
        auditor_svc = ShardAuditTrailService(ledger)
        certificate = auditor_svc.issue_rollback_audit(
            order_id=args.order_id,
            ticket_id=args.ticket_id,
            mode=args.mode,
            settle_ms=args.settle_ms,
            poll_interval_ms=args.poll_interval_ms,
            max_wait_ms=args.max_wait_ms,
        )
        output = certificate.to_dict()
    elif args.command == "search":
        retriever = FacetRetrieverService(ledger, topology)
        resp = retriever.search(
            FacetSearchQuery(
                text_query=args.query,
                region_bucket=args.region,
                price_band=args.price_band,
                brand=args.brand,
                target_price_wan=args.target_price,
                target_mileage_km=args.target_mileage,
                top_k=args.top_k,
            )
        )
        output = resp.to_dict()
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
