"""Tests for rollback-order-scoped audit issuance.

Covers the concurrency adjudication contract from the task:

* a certificate is anchored to the exact rollback ticket version pair and the exact
  delisting-record watermark (every audit binding reconciles the same version + tombstones);
* late concurrent tombstone writes are absorbed into the issued result (never disappear);
* quiescence waiting defers issuance instead of signing an unrepresentative snapshot;
* snapshot mode is explicitly adjudicated as a non-final bound boundary;
* retrying the same rollback order replays one identical canonical certificate
  (single issuance row, single audit ledger row, no second caliber);
* the HTTP dispatch layer and CLI expose the same issuance flow.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from car_listing_shard.api import ShardApiContext, dispatch_call
from car_listing_shard.cli import main as cli_main
from car_listing_shard.core.shard_ledger_db import AuditQuiescenceTimeoutError, ShardLedgerDB, load_topology_config
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.shard_audit_trail.contracts import (
    VERDICT_BOUND_SNAPSHOT,
    VERDICT_FINAL_EFFECTIVE,
    RollbackAuditCertificate,
)
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
# LSVAM4187N2100001 is the single north__midrange document in gen_1 (beijing, 15.8w).
NORTH_MIDRANGE_GEN1_VIN = "LSVAM4187N2100001"


class RollbackAuditIssuanceTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmp.name)
        self.ledger = ShardLedgerDB(self.data_dir)
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.rollback = RollbackCoordinatorService(self.ledger)
        self.auditor = ShardAuditTrailService(self.ledger)

        g1 = self.parser.parse_feed_file(
            SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records
        self.b1 = self.builder.build_generation("gen_1", 1, g1, carry_forward_active=False)
        self.pointers.commit_build_result(self.b1, actor="test_setup", reason="gen1")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def publish_gen2(self) -> None:
        g2 = self.parser.parse_feed_file(
            SAMPLE_DIR / "national_listings_gen2.jsonl", evaluation_ts_ms=1765000000000
        ).accepted_records
        b2 = self.builder.build_generation("gen_2", 2, g2, carry_forward_active=True)
        self.pointers.commit_build_result(b2, actor="test_setup", reason="gen2")

    def rollback_north_midrange(self, order_id: str | None = None):
        self.publish_gen2()
        return self.rollback.rollback(
            target_generation_id="gen_1",
            shard_keys=["north__midrange"],
            actor="audit_test",
            reason="rollback_audit_drill",
            order_id=order_id,
        )

    def issuance_row_count(self, order_id: str) -> int:
        conn = self.ledger.connect()
        try:
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM rollback_audit_issuances WHERE order_id = ?",
                    (order_id,),
                ).fetchone()[0]
            )
        finally:
            conn.close()

    def rbau_audit_row_count(self, certificate_id: str) -> int:
        conn = self.ledger.connect()
        try:
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM audit_records WHERE audit_id = ?",
                    (certificate_id,),
                ).fetchone()[0]
            )
        finally:
            conn.close()


class TestRollbackAuditIssuance(RollbackAuditIssuanceTestBase):
    def test_certificate_binds_exact_ticket_version_and_full_tombstone_set(self) -> None:
        ticket = self.rollback_north_midrange()
        # A delist in a different shard must still appear in the certificate coverage set,
        # while the north__midrange binding scopes only its applicable records.
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="L6T7944Z6N2100015", reason="sold", sold_at_ms=1764990400000)]
        )

        cert = self.auditor.issue_rollback_audit(ticket_id=ticket.ticket_id)

        self.assertTrue(cert.certificate_id.startswith("rbau-"))
        self.assertEqual(cert.certificate_id, cert.audit_id)
        self.assertEqual(cert.order_id, ticket.ticket_id)
        self.assertEqual(cert.ticket_id, ticket.ticket_id)
        self.assertEqual(cert.caliber, "rollback_order_audit_v1")

        self.assertEqual(len(cert.version_bindings), 1)
        binding = cert.version_bindings[0]
        self.assertEqual(binding.shard_key, "north__midrange")
        self.assertEqual(binding.ticket_id, ticket.ticket_id)
        self.assertEqual(binding.rollback_to_generation_id, "gen_1")
        self.assertEqual(binding.rollback_from_generation_id, "gen_2")
        self.assertEqual(binding.rollback_from_version, 2)
        self.assertEqual(binding.rollback_to_version, 3)
        self.assertEqual(binding.active_generation_id, "gen_1")
        self.assertEqual(binding.active_pointer_version, 3)
        self.assertTrue(binding.version_matches_rollback)
        self.assertTrue(binding.checksum_valid)
        self.assertTrue(binding.doc_count_consistent)
        self.assertEqual(binding.physical_zombie_vins, ())

        # The full delisting ledger is pinned to one watermark and quoted verbatim.
        self.assertGreaterEqual(cert.tombstone_watermark["journal_max_seq"], 1)
        self.assertTrue(cert.tombstone_watermark["ledger_digest"])
        covered_vins = {(e.vin, e.shard_key) for e in cert.tombstone_records}
        self.assertIn(("L6T7944Z6N2100015", "west__economy"), covered_vins)
        # The west tombstone is not applicable to the north__midrange binding.
        self.assertNotIn("L6T7944Z6N2100015", binding.applicable_tombstone_vins)

        self.assertEqual(cert.adjudication.verdict, VERDICT_FINAL_EFFECTIVE)
        self.assertTrue(cert.adjudication.represents_final_state)
        self.assertIn("tombstone_write_quiescence_confirmed", cert.adjudication.basis_codes)
        self.assertIn("rollback_version_boundary_matched", cert.adjudication.basis_codes)
        self.assertTrue(cert.passed)
        self.assertEqual(cert.total_physical_zombies, 0)
        self.assertFalse(cert.replayed)

        # Persisted in both the issuance ledger and the generic audit ledger.
        listed = self.auditor.list_rollback_audits()
        self.assertEqual([c.certificate_id for c in listed], [cert.certificate_id])
        audit_records = self.auditor.list_audit_records(limit=50)
        self.assertIn(cert.certificate_id, [r["audit_id"] for r in audit_records])
        stored = self.auditor.get_rollback_audit(ticket_id=ticket.ticket_id)
        self.assertIsNotNone(stored)
        self.assertEqual(stored.report_checksum, cert.report_checksum)
        self.assertTrue(stored.replayed)

    def test_issue_without_arguments_starts_from_latest_recovery_record(self) -> None:
        ticket = self.rollback_north_midrange()
        cert = self.auditor.issue_rollback_audit()
        self.assertEqual(cert.ticket_id, ticket.ticket_id)
        self.assertEqual(cert.order_id, ticket.ticket_id)
        self.assertEqual(len(cert.version_bindings), 1)
        self.assertEqual(cert.version_bindings[0].rollback_to_generation_id, "gen_1")

    def test_positional_ticket_and_alias_keywords_share_one_certificate(self) -> None:
        ticket = self.rollback_north_midrange(order_id="ORDER-ALIAS-1")
        # Canonical issuance under the stable client order id (keyword alias form).
        c1 = self.auditor.issue_rollback_audit(
            rollback_order_id="ORDER-ALIAS-1", settle_seconds=0.05, max_wait_seconds=2.0
        )
        self.assertEqual(c1.order_id, "ORDER-ALIAS-1")
        # Positional ticket-id string with the rbk- prefix replays the same certificate.
        c2 = self.auditor.issue_rollback_audit(ticket.ticket_id)
        self.assertEqual(c2.certificate_id, c1.certificate_id)
        self.assertTrue(c2.replayed)
        # Positional RollbackTicket object with the alternate service alias name.
        c3 = self.auditor.issue_audit_for_rollback_order(ticket)
        self.assertEqual(c3.certificate_id, c1.certificate_id)
        self.assertTrue(c3.replayed)
        # Convenience projection fields are present and JSON-safe.
        payload = c1.to_dict()
        self.assertEqual(payload["rollback_order_id"], "ORDER-ALIAS-1")
        self.assertIsInstance(payload["tombstone_vins"], list)
        self.assertEqual(payload["rollback_bindings"], payload["version_bindings"])
        json.dumps(payload, ensure_ascii=False)
        self.assertEqual(self.issuance_row_count("ORDER-ALIAS-1"), 1)
        conn = self.ledger.connect()
        try:
            ticket_rows = conn.execute(
                "SELECT COUNT(*) FROM rollback_audit_issuances WHERE ticket_id = ?",
                (ticket.ticket_id,),
            ).fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(int(ticket_rows), 1)

    def test_retry_same_order_returns_one_identical_certificate(self) -> None:
        ticket = self.rollback_north_midrange(order_id="ROLLBACK-ORDER-IDEMPOTENT-1")

        first = self.auditor.issue_rollback_audit(order_id="ROLLBACK-ORDER-IDEMPOTENT-1")
        retry_by_order = self.auditor.issue_rollback_audit(order_id="ROLLBACK-ORDER-IDEMPOTENT-1")
        retry_by_ticket = self.auditor.issue_rollback_audit(ticket_id=ticket.ticket_id)

        self.assertEqual(retry_by_order.certificate_id, first.certificate_id)
        self.assertEqual(retry_by_order.report_checksum, first.report_checksum)
        self.assertEqual(retry_by_ticket.certificate_id, first.certificate_id)
        self.assertTrue(retry_by_order.replayed)
        self.assertTrue(retry_by_ticket.replayed)
        # The signed content (excluding the replay flag) is byte-for-byte the same caliber.
        self.assertEqual(
            retry_by_order.to_dict()["adjudication"], first.to_dict()["adjudication"]
        )
        self.assertEqual(
            [b.to_dict() for b in retry_by_order.version_bindings],
            [b.to_dict() for b in first.version_bindings],
        )
        self.assertEqual(self.issuance_row_count("ROLLBACK-ORDER-IDEMPOTENT-1"), 1)
        self.assertEqual(self.rbau_audit_row_count(first.certificate_id), 1)

        # A delist written AFTER the certificate was signed is outside that frozen boundary;
        # retrying the order must still return the original result, not a second caliber.
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LPOSTISSUE0000001", reason="late_after_sign", sold_at_ms=1)]
        )
        after_late_write = self.auditor.issue_rollback_audit(order_id="ROLLBACK-ORDER-IDEMPOTENT-1")
        self.assertEqual(after_late_write.certificate_id, first.certificate_id)
        self.assertNotIn("LPOSTISSUE0000001", [e.vin for e in after_late_write.tombstone_records])
        self.assertEqual(self.issuance_row_count("ROLLBACK-ORDER-IDEMPOTENT-1"), 1)

        # The rollback order itself is also idempotent at the coordinator layer.
        replay_ticket = self.rollback.rollback(
            target_generation_id="gen_1",
            shard_keys=["north__midrange"],
            order_id="ROLLBACK-ORDER-IDEMPOTENT-1",
        )
        self.assertEqual(replay_ticket.ticket_id, ticket.ticket_id)
        transitions = self.pointers.list_history(limit=100)
        rollback_rows = [e for e in transitions if e.action == "rollback" and e.ticket_id == ticket.ticket_id]
        self.assertEqual(len(rollback_rows), 1)


class TestConcurrentTombstoneWrites(RollbackAuditIssuanceTestBase):
    def test_watermark_movement_during_poll_is_absorbed_into_signed_certificate(self) -> None:
        ticket = self.rollback_north_midrange()
        state = {"hook_done": False}

        def move_watermark_on_first_poll(poll_index: int, _watermark: dict) -> None:
            # Deterministic in-thread concurrency seam: land a late delist while the
            # issuer is inside its quiescence polling loop.
            if poll_index == 1 and not state["hook_done"]:
                state["hook_done"] = True
                self.sweeper.mark_tombstones(
                    [
                        TombstoneMarkRequest(
                            vin=NORTH_MIDRANGE_GEN1_VIN,
                            reason="concurrent_late_delist",
                            sold_at_ms=1765000200000,
                        )
                    ]
                )

        cert = self.auditor.issue_rollback_audit(
            ticket_id=ticket.ticket_id,
            settle_ms=30.0,
            poll_interval_ms=5.0,
            max_wait_ms=5000.0,
            probe_hook=move_watermark_on_first_poll,
        )

        covered = {(e.vin, e.reason) for e in cert.tombstone_records}
        self.assertIn((NORTH_MIDRANGE_GEN1_VIN, "concurrent_late_delist"), covered)
        binding = cert.version_bindings[0]
        self.assertIn(NORTH_MIDRANGE_GEN1_VIN, binding.applicable_tombstone_vins)
        # The late record sits physically in the rolled-back gen_1 manifest and is active:
        # M7 correctly reports it as an unswept zombie rather than hiding the record.
        self.assertIn(NORTH_MIDRANGE_GEN1_VIN, binding.physical_zombie_vins)
        self.assertTrue(
            any(f.code == "unswept_zombie_listings" and f.shard_key == "north__midrange" for f in cert.findings)
        )
        self.assertGreaterEqual(cert.adjudication.observed_journal_events, 1)
        self.assertIn("concurrent_delist_writes_absorbed_before_signing", cert.adjudication.basis_codes)
        self.assertEqual(cert.adjudication.verdict, VERDICT_FINAL_EFFECTIVE)
        self.assertFalse(cert.passed)  # strict zero-zombie gate honestly fails until sweep

        # The issued certificate is the single canonical result for this ticket.
        retry = self.auditor.issue_rollback_audit(ticket_id=ticket.ticket_id)
        self.assertEqual(retry.certificate_id, cert.certificate_id)
        self.assertEqual(self.rbau_audit_row_count(cert.certificate_id), 1)

    def test_real_thread_late_delist_burst_is_fully_covered_and_retry_is_stable(self) -> None:
        ticket = self.rollback_north_midrange(order_id="ROLLBACK-RACE-THREAD")
        late_vins = [f"LTRACETHREAD{i:011d}" for i in range(4)]
        start_writer = threading.Event()
        writer_done = threading.Event()
        issuer_holder: dict[str, object] = {}
        writer_error: list[BaseException] = []
        hook_state = {"fired": False}

        def hook(poll_index: int, _watermark: dict) -> None:
            # Deterministic cross-thread coordination: release the real writer at the
            # first poll and block the issuer's polling loop until the burst commits,
            # so the next watermark probe observes the concurrent write events.
            if poll_index == 1 and not hook_state["fired"]:
                hook_state["fired"] = True
                start_writer.set()
                writer_done.wait(timeout=10.0)

        def late_writer() -> None:
            try:
                if not start_writer.wait(timeout=5.0):
                    return
                self.sweeper.mark_tombstones(
                    [
                        TombstoneMarkRequest(
                            vin=vin,
                            reason="threaded_late_delist",
                            sold_at_ms=1765000300000,
                            shard_key="north__midrange",
                        )
                        for vin in late_vins
                    ]
                )
            except BaseException as exc:  # pragma: no cover - surfaced via assertion
                writer_error.append(exc)
            finally:
                writer_done.set()

        def issuer() -> None:
            try:
                issuer_holder["cert"] = self.auditor.issue_rollback_audit(
                    order_id="ROLLBACK-RACE-THREAD",
                    probe_hook=hook,
                    settle_ms=30.0,
                    poll_interval_ms=5.0,
                    max_wait_ms=8000.0,
                )
            except BaseException as exc:  # pragma: no cover - surfaced via assertion
                issuer_holder["error"] = exc

        writer_thread = threading.Thread(target=late_writer, name="late-tombstone-writer")
        issuer_thread = threading.Thread(target=issuer, name="rollback-audit-issuer")
        writer_thread.start()
        issuer_thread.start()
        writer_thread.join(timeout=10.0)
        issuer_thread.join(timeout=15.0)

        self.assertTrue(writer_done.is_set(), msg="late writer never completed")
        self.assertFalse(writer_error, msg=f"late writer failed: {writer_error!r}")
        self.assertNotIn("error", issuer_holder, msg=f"issuer failed: {issuer_holder.get('error')!r}")
        cert = issuer_holder["cert"]
        self.assertIsInstance(cert, RollbackAuditCertificate)

        covered_vins = {entry.vin for entry in cert.tombstone_records}
        for vin in late_vins:
            self.assertIn(vin, covered_vins, msg=f"late delist {vin} vanished from issued audit")
        binding = cert.version_bindings[0]
        for vin in late_vins:
            self.assertIn(vin, binding.applicable_tombstone_vins)
        self.assertTrue(binding.version_matches_rollback)
        self.assertGreaterEqual(cert.adjudication.observed_journal_events, len(late_vins))
        self.assertIn("concurrent_delist_writes_absorbed_before_signing", cert.adjudication.basis_codes)
        self.assertEqual(cert.adjudication.verdict, VERDICT_FINAL_EFFECTIVE)

        retry = self.auditor.issue_rollback_audit(order_id="ROLLBACK-RACE-THREAD")
        self.assertEqual(retry.certificate_id, cert.certificate_id)
        self.assertEqual(self.issuance_row_count("ROLLBACK-RACE-THREAD"), 1)

    def test_snapshot_mode_is_adjudicated_non_final_and_frozen_on_retry(self) -> None:
        ticket = self.rollback_north_midrange(order_id="ROLLBACK-SNAPSHOT")
        cert = self.auditor.issue_rollback_audit(order_id="ROLLBACK-SNAPSHOT", mode="snapshot")

        self.assertEqual(cert.adjudication.verdict, VERDICT_BOUND_SNAPSHOT)
        self.assertFalse(cert.adjudication.represents_final_state)
        self.assertIn("fast_snapshot_caliber", cert.adjudication.basis_codes)
        self.assertTrue(cert.adjudication.basis_messages)
        self.assertEqual(len(cert.tombstone_records), 0)

        # A concurrent/late write after the pin is not silently folded into the signed
        # snapshot; retrying the order returns the same frozen caliber certificate.
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin="LSNAPSHOTLATE00001", reason="after_pin", sold_at_ms=1)]
        )
        retry = self.auditor.issue_rollback_audit(order_id="ROLLBACK-SNAPSHOT", mode="auto")
        self.assertEqual(retry.certificate_id, cert.certificate_id)
        self.assertEqual(retry.adjudication.verdict, VERDICT_BOUND_SNAPSHOT)
        self.assertNotIn("LSNAPSHOTLATE00001", [e.vin for e in retry.tombstone_records])
        self.assertEqual(self.issuance_row_count("ROLLBACK-SNAPSHOT"), 1)

    def test_quiescence_timeout_defers_issuance_without_persisting_result(self) -> None:
        self.rollback_north_midrange(order_id="ROLLBACK-TIMEOUT")
        stop_churn = threading.Event()

        def churn_writer() -> None:
            index = 0
            while not stop_churn.is_set():
                self.sweeper.mark_tombstones(
                    [
                        TombstoneMarkRequest(
                            vin=f"LCHURN{index:014d}",
                            reason="continuous_concurrent_delist",
                            sold_at_ms=1,
                            shard_key="*",
                        )
                    ]
                )
                index += 1
                time.sleep(0.002)

        churn_thread = threading.Thread(target=churn_writer, name="churn-tombstone-writer")
        churn_thread.start()
        time.sleep(0.05)  # ensure the write stream is already active

        try:
            with self.assertRaises(AuditQuiescenceTimeoutError) as context:
                self.auditor.issue_rollback_audit(
                    order_id="ROLLBACK-TIMEOUT-AUDIT",
                    settle_ms=200.0,
                    poll_interval_ms=2.0,
                    max_wait_ms=150.0,
                )
            self.assertEqual(context.exception.order_key, "ROLLBACK-TIMEOUT-AUDIT")
            self.assertGreater(context.exception.waited_ms, 0)
            self.assertIn("journal_max_seq", context.exception.watermark)

            # Deferred issuance must not leave a valid certificate behind.
            self.assertEqual(self.issuance_row_count("ROLLBACK-TIMEOUT-AUDIT"), 0)
            conn = self.ledger.connect()
            try:
                rbau_rows = conn.execute(
                    "SELECT COUNT(*) FROM audit_records WHERE audit_id LIKE 'rbau-%'"
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(int(rbau_rows), 0)
        finally:
            stop_churn.set()
            churn_thread.join(timeout=5.0)

        # Once writes settle, the retry issues the one canonical result covering the burst.
        cert = self.auditor.issue_rollback_audit(
            order_id="ROLLBACK-TIMEOUT-AUDIT",
            settle_ms=25.0,
            poll_interval_ms=5.0,
            max_wait_ms=5000.0,
        )
        self.assertEqual(cert.adjudication.verdict, VERDICT_FINAL_EFFECTIVE)
        self.assertGreaterEqual(len(cert.tombstone_records), 10)
        retry = self.auditor.issue_rollback_audit(order_id="ROLLBACK-TIMEOUT-AUDIT")
        self.assertEqual(retry.certificate_id, cert.certificate_id)
        self.assertEqual(self.issuance_row_count("ROLLBACK-TIMEOUT-AUDIT"), 1)


class TestRollbackAuditApiAndCli(RollbackAuditIssuanceTestBase):
    def test_http_dispatch_issues_and_replays_certificate(self) -> None:
        sample_rows = [
            json.loads(line)
            for line in SAMPLE_DIR.joinpath("national_listings_gen1.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        gen2_rows = [
            json.loads(line)
            for line in SAMPLE_DIR.joinpath("national_listings_gen2.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        ctx = ShardApiContext(self.data_dir)

        code, pub1 = dispatch_call(
            "POST", "/api/publish",
            {"generation_id": "api_gen_1", "batch_seq": 1, "evaluation_ts_ms": 1765000000000, "records": sample_rows},
            None, ctx,
        )
        self.assertEqual(code, 200, pub1)
        code, pub2 = dispatch_call(
            "POST", "/api/publish",
            {"generation_id": "api_gen_2", "batch_seq": 2, "evaluation_ts_ms": 1765000000000, "records": gen2_rows},
            None, ctx,
        )
        self.assertEqual(code, 200, pub2)

        code, rb = dispatch_call(
            "POST", "/api/rollback",
            {
                "target_generation_id": "api_gen_1",
                "shard_keys": ["north__midrange"],
                "reason": "api_audit_drill",
                "order_id": "API-ROLLBACK-ORDER-1",
            },
            None, ctx,
        )
        self.assertEqual(code, 200, rb)
        self.assertEqual(rb["reverted_shard_count"], 1)

        code, cert = dispatch_call(
            "POST", "/api/audit/rollback", {"order_id": "API-ROLLBACK-ORDER-1"}, None, ctx
        )
        self.assertEqual(code, 200, cert)
        self.assertTrue(cert["certificate_id"].startswith("rbau-"))
        self.assertEqual(cert["adjudication"]["verdict"], VERDICT_FINAL_EFFECTIVE)
        self.assertEqual(len(cert["version_bindings"]), 1)
        self.assertTrue(cert["version_bindings"][0]["version_matches_rollback"])

        # Retry through the alias route returns the same certificate.
        code, replay = dispatch_call(
            "POST", "/api/rollback/audit", {"order_id": "API-ROLLBACK-ORDER-1"}, None, ctx
        )
        self.assertEqual(code, 200, replay)
        self.assertEqual(replay["certificate_id"], cert["certificate_id"])
        self.assertTrue(replay["replayed"])

        # GET by order id and listing.
        code, fetched = dispatch_call(
            "GET", "/api/audit/rollback", None, {"order_id": ["API-ROLLBACK-ORDER-1"]}, ctx
        )
        self.assertEqual(code, 200, fetched)
        self.assertEqual(fetched["certificate_id"], cert["certificate_id"])

        code, listing = dispatch_call("GET", "/api/audit/rollback", None, None, ctx)
        self.assertEqual(code, 200)
        self.assertGreaterEqual(len(listing["certificates"]), 1)

        code, missing = dispatch_call(
            "GET", "/api/audit/rollback", None, {"order_id": ["does-not-exist"]}, ctx
        )
        self.assertEqual(code, 404, missing)
        self.assertEqual(missing["error"], "rollback_audit_not_found")

    def test_cli_audit_rollback_command_is_idempotent(self) -> None:
        ticket = self.rollback_north_midrange(order_id="CLI-ROLLBACK-ORDER-1")
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            exit_code = cli_main(
                ["--data-dir", str(self.data_dir), "audit-rollback", "--ticket-id", ticket.ticket_id]
            )
        self.assertEqual(exit_code, 0)
        first = json.loads(stdout.getvalue())
        self.assertTrue(first["certificate_id"].startswith("rbau-"))
        self.assertEqual(first["ticket_id"], ticket.ticket_id)

        stdout2 = io.StringIO()
        with contextlib.redirect_stdout(stdout2):
            exit_code2 = cli_main(
                ["--data-dir", str(self.data_dir), "audit-rollback", "--order-id", ticket.ticket_id]
            )
        self.assertEqual(exit_code2, 0)
        second = json.loads(stdout2.getvalue())
        self.assertEqual(second["certificate_id"], first["certificate_id"])
        self.assertTrue(second["replayed"])


if __name__ == "__main__":
    unittest.main()
