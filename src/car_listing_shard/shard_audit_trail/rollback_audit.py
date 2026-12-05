"""Rollback-order-scoped audit issuance with concurrent delist-write adjudication.

This module implements the M7 issuance protocol for a single version-rollback order:

1. Resolve the rollback recovery records (``pointer_transitions`` rows carrying the
   rollback ``ticket_id``) so every audit binding is pinned to the exact rollback
   version pair recorded by M5.
2. Take a monotonic tombstone watermark (append-only write journal + full ledger
   content digest).
3. Adjudicate whether a fast audit-start snapshot can represent the final effective
   state. Under the default ``auto``/``quiesce`` policy the issuer waits for the
   delist write stream to settle (watermark stable across a settle window) and then
   signs inside a ``BEGIN IMMEDIATE`` transaction that re-validates the watermark,
   so late concurrent delisting records are absorbed into the signed boundary and
   can never vanish from the issued certificate.
4. Persist one canonical certificate per rollback order (``order_id`` primary key).
   Retries and concurrent callers replay the same certificate: same
   ``certificate_id``, same checksum, same caliber — never a second divergent result.

The explicit ``snapshot`` mode keeps the fast "audit-start boundary" trade-off but
the adjudication verdict is then ``bound_snapshot`` with
``represents_final_state=False`` and a written basis, so a pinned slice is never
misrepresented as the final effective state.
"""

from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass
from typing import Any, Callable

from car_listing_shard.core.shard_ledger_db import (
    AuditQuiescenceTimeoutError,
    RollbackTargetError,
    ShardLedgerDB,
    canonical_digest,
)
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.contracts import ShardPointerState
from car_listing_shard.shard_audit_trail.contracts import (
    ISSUANCE_MODE_AUTO,
    ISSUANCE_MODE_QUIESCE,
    ISSUANCE_MODE_SNAPSHOT,
    ROLLBACK_AUDIT_CALIBER,
    VERDICT_BOUND_SNAPSHOT,
    VERDICT_FINAL_EFFECTIVE,
    AdjudicationDecision,
    AuditFinding,
    RollbackAuditCertificate,
    RollbackVersionBinding,
    ShardIntegrityCheck,
    TombstoneCoverageEntry,
)
from car_listing_shard.shard_audit_trail.ledger_verifier import verify_single_shard

# Default concurrency policy timings (milliseconds). Small enough for interactive
# tests, long enough to absorb a single in-flight delist burst on a busy CI host.
DEFAULT_SETTLE_MS = 25.0
DEFAULT_POLL_INTERVAL_MS = 5.0
DEFAULT_MAX_WAIT_MS = 10_000.0


class _AlreadyIssued(Exception):
    """Internal signal: the order already has a persisted canonical certificate."""

    def __init__(self, row: sqlite3.Row) -> None:
        self.row = row


@dataclass(frozen=True)
class QuiescenceObservation:
    """Result of polling the tombstone watermark until (or failing to reach) settle."""

    watermark: dict[str, Any]
    poll_count: int
    waited_ms: int
    timed_out: bool
    journal_events_observed: int


def read_tombstone_watermark(
    ledger_db: ShardLedgerDB,
    conn: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """Return a monotonic, content-addressed watermark of the delist ledger.

    ``journal_max_seq`` advances per appended write event; ``ledger_digest`` covers
    the exact current ``(vin, shard_key, status, marked_at_ms)`` projection so an
    UPSERT that re-marks an existing tombstone also moves the watermark.
    """
    own_connection = conn is None
    active_conn = conn if conn is not None else ledger_db.connect()
    try:
        ledger_row = active_conn.execute(
            "SELECT COUNT(*) AS row_count, COALESCE(MAX(marked_at_ms), 0) AS max_marked_at_ms "
            "FROM tombstone_ledger"
        ).fetchone()
        journal_row = active_conn.execute(
            "SELECT COUNT(*) AS row_count, COALESCE(MAX(seq), 0) AS max_seq "
            "FROM tombstone_write_journal"
        ).fetchone()
        projection = active_conn.execute(
            """
            SELECT vin, shard_key, status, marked_at_ms
            FROM tombstone_ledger
            ORDER BY shard_key ASC, vin ASC
            """
        ).fetchall()
        ledger_digest = canonical_digest(
            [
                [str(r["vin"]), str(r["shard_key"]), str(r["status"]), int(r["marked_at_ms"])]
                for r in projection
            ]
        )
        return {
            "journal_max_seq": int(journal_row["max_seq"]),
            "journal_row_count": int(journal_row["row_count"]),
            "ledger_row_count": int(ledger_row["row_count"]),
            "max_marked_at_ms": int(ledger_row["max_marked_at_ms"]),
            "ledger_digest": ledger_digest,
        }
    finally:
        if own_connection:
            active_conn.close()


def load_tombstone_entries(conn: sqlite3.Connection) -> list[TombstoneCoverageEntry]:
    """Load the exact delisting records covered by one issuance boundary."""
    rows = conn.execute(
        """
        SELECT t.vin AS vin, t.shard_key AS shard_key, t.reason AS reason,
               t.sold_at_ms AS sold_at_ms, t.marked_at_ms AS marked_at_ms,
               t.status AS status,
               (
                   SELECT MAX(j.seq) FROM tombstone_write_journal j
                   WHERE j.vin = t.vin AND j.shard_key = t.shard_key
               ) AS journal_seq
        FROM tombstone_ledger t
        ORDER BY t.shard_key ASC, t.vin ASC
        """
    ).fetchall()
    return [
        TombstoneCoverageEntry(
            vin=str(r["vin"]),
            shard_key=str(r["shard_key"]),
            reason=str(r["reason"]),
            sold_at_ms=int(r["sold_at_ms"]),
            marked_at_ms=int(r["marked_at_ms"]),
            status=str(r["status"]),
            journal_seq=int(r["journal_seq"]) if r["journal_seq"] is not None else None,
        )
        for r in rows
    ]


def load_rollback_boundary(conn: sqlite3.Connection, ticket_id: str) -> list[sqlite3.Row]:
    """Load the append-only rollback recovery transitions for one rollback ticket."""
    rows = conn.execute(
        """
        SELECT * FROM pointer_transitions
        WHERE action = 'rollback' AND ticket_id = ?
        ORDER BY transition_id ASC
        """,
        (ticket_id,),
    ).fetchall()
    if not rows:
        raise RollbackTargetError(
            f"No rollback recovery records found for ticket '{ticket_id}'; "
            "run the multi-shard rollback before issuing its audit result."
        )
    return list(rows)


def find_latest_rollback_ticket_id(conn: sqlite3.Connection) -> str | None:
    """Return the most recent rollback ticket recorded in the recovery lineage."""
    row = conn.execute(
        """
        SELECT ticket_id FROM pointer_transitions
        WHERE action = 'rollback' AND ticket_id IS NOT NULL
        GROUP BY ticket_id
        ORDER BY MAX(transition_id) DESC
        LIMIT 1
        """
    ).fetchone()
    return str(row["ticket_id"]) if row is not None else None


def resolve_order_ticket_id(conn: sqlite3.Connection, order_id: str | None) -> str | None:
    """Resolve a stable client rollback order id to its executed rollback ticket."""
    if not order_id:
        return None
    row = conn.execute(
        "SELECT ticket_id FROM rollback_orders WHERE order_id = ?",
        (order_id,),
    ).fetchone()
    return str(row["ticket_id"]) if row is not None else None


def wait_for_tombstone_quiescence(
    ledger_db: ShardLedgerDB,
    *,
    settle_ms: float = DEFAULT_SETTLE_MS,
    poll_interval_ms: float = DEFAULT_POLL_INTERVAL_MS,
    max_wait_ms: float = DEFAULT_MAX_WAIT_MS,
    now_ms: Callable[[], int] | None = None,
    sleep: Callable[[float], None] | None = None,
    probe_hook: Callable[[int, dict[str, Any]], None] | None = None,
) -> QuiescenceObservation:
    """Poll the tombstone watermark until it stays unchanged for ``settle_ms``.

    Every watermark advance resets the stability timer and is counted as an observed
    concurrent write event. The function never holds a transaction or connection
    across sleeps, so concurrent ``mark_tombstones`` writers are not blocked by
    probing.
    """
    clock = now_ms if now_ms is not None else lambda: int(time.time() * 1000)
    do_sleep = sleep if sleep is not None else time.sleep

    start = clock()
    last_watermark = read_tombstone_watermark(ledger_db)
    stable_since = start
    poll_count = 0
    journal_events = 0
    seen_max_seq = int(last_watermark["journal_max_seq"])

    while True:
        do_sleep(max(0.0, float(poll_interval_ms)) / 1000.0)
        poll_count += 1
        watermark = read_tombstone_watermark(ledger_db)

        current_max_seq = int(watermark["journal_max_seq"])
        if current_max_seq > seen_max_seq:
            journal_events += current_max_seq - seen_max_seq
            seen_max_seq = current_max_seq

        if probe_hook is not None:
            probe_hook(poll_count, watermark)

        now = clock()
        if watermark == last_watermark and now - stable_since >= settle_ms:
            return QuiescenceObservation(
                watermark=watermark,
                poll_count=poll_count,
                waited_ms=max(0, now - start),
                timed_out=False,
                journal_events_observed=journal_events,
            )

        if watermark != last_watermark:
            last_watermark = watermark
            stable_since = now

        if now - start >= max_wait_ms:
            return QuiescenceObservation(
                watermark=watermark,
                poll_count=poll_count,
                waited_ms=max(0, now - start),
                timed_out=True,
                journal_events_observed=journal_events,
            )


def adjudicate_issuance(
    *,
    mode: str,
    start_watermark: dict[str, Any],
    stable_watermark: dict[str, Any] | None,
    signing_watermark: dict[str, Any],
    observation: QuiescenceObservation | None,
    movement_revalidations: int,
    all_version_bindings_matched: bool,
    settle_ms: float,
    poll_interval_ms: float,
) -> AdjudicationDecision:
    """Pure adjudication: decide whether the signed boundary represents final state.

    The decision rule is deliberately explicit and auditable:

    * ``snapshot`` pins the audit-start boundary and is never certified as final;
      late writes after the pin are outside the certificate's scope.
    * ``auto``/``quiesce`` signs only after the watermark has been stable for the
      settle window; any movement observed during waiting is absorbed by re-settling,
      and any movement between the last probe and the signing lock is absorbed inside
      the atomic signing transaction. The resulting certificate can represent the
      final effective state at its serialization boundary.
    """
    codes: list[str] = []
    messages: list[str] = []

    if mode == ISSUANCE_MODE_SNAPSHOT:
        verdict = VERDICT_BOUND_SNAPSHOT
        represents_final = False
        policy = "pin_audit_start_version_and_tombstone_boundary_fast_issuance"
        codes.append("fast_snapshot_caliber")
        codes.append("boundary_watermark_pinned_at_audit_start")
        messages.append(
            "Fast issuance used the version pointers and delist records present at audit "
            "start. The result is a pinned-boundary certificate and is NOT adjudicated as "
            "the final effective state; delist writes committing after the pin are excluded "
            "by scope rather than silently dropped."
        )
        if observation is not None and observation.journal_events_observed > 0:
            codes.append("concurrent_delist_writes_detected_but_not_waited")
            messages.append(
                f"{observation.journal_events_observed} concurrent tombstone write event(s) "
                "were observed while the snapshot policy still pinned the start boundary."
            )
    else:
        verdict = VERDICT_FINAL_EFFECTIVE
        represents_final = True
        policy = "wait_for_tombstone_quiescence_then_revalidate_and_atomically_sign"
        codes.append("tombstone_write_quiescence_confirmed")
        messages.append(
            f"Tombstone watermark {str(signing_watermark.get('ledger_digest', ''))[:12]} "
            f"remained stable for a {settle_ms:g}ms settle window "
            f"(poll interval {poll_interval_ms:g}ms, {observation.poll_count if observation else 0} poll(s))."
        )
        if observation is not None and observation.journal_events_observed > 0:
            codes.append("concurrent_delist_writes_absorbed_before_signing")
            messages.append(
                f"Detected {observation.journal_events_observed} monotonic tombstone journal "
                "event(s) from concurrent delist writes; the stability timer reset and the "
                "issuance re-waited until the advanced watermark settled, so every late "
                "delisting record is covered by the signed result."
            )
        if movement_revalidations > 0:
            codes.append("signing_boundary_revalidated_under_immediate_lock")
            messages.append(
                "The watermark advanced between the final quiescence probe and acquiring the "
                "signing write lock; the additional committed delist records were absorbed "
                "inside the atomic BEGIN IMMEDIATE signing transaction."
            )
        if all_version_bindings_matched:
            codes.append("rollback_version_boundary_matched")
            messages.append(
                "Every audit binding points at the exact rollback transition target "
                "(generation_id + pointer_version + manifest checksum) recorded for the ticket."
            )
        else:
            codes.append("rollback_version_boundary_drift_detected")
            messages.append(
                "One or more live pointers no longer match the rollback recovery target; "
                "the certificate records the drift as an error finding."
            )

    return AdjudicationDecision(
        mode=mode,
        verdict=verdict,
        represents_final_state=represents_final,
        policy=policy,
        basis_codes=tuple(codes),
        basis_messages=tuple(messages),
        poll_count=observation.poll_count if observation else 0,
        waited_ms=observation.waited_ms if observation else 0,
        settle_window_ms=float(settle_ms),
        poll_interval_ms=float(poll_interval_ms),
        observed_journal_events=observation.journal_events_observed if observation else 0,
        movement_revalidations=movement_revalidations,
        watermark_start=dict(start_watermark),
        watermark_stable=dict(stable_watermark) if stable_watermark is not None else None,
        watermark_signing=dict(signing_watermark),
    )


class RollbackAuditIssuer:
    """Issues and replays the single canonical audit certificate for a rollback order."""

    def __init__(
        self,
        ledger_db: ShardLedgerDB,
        retriever: FacetRetrieverService | None = None,
    ) -> None:
        self.ledger_db = ledger_db
        self.retriever = retriever or FacetRetrieverService(ledger_db)

    # ------------------------------------------------------------------ public API

    def issue(
        self,
        order_id: str | Any | None = None,
        ticket_id: str | None = None,
        *,
        ticket: Any = None,
        mode: str = ISSUANCE_MODE_AUTO,
        settle_ms: float = DEFAULT_SETTLE_MS,
        poll_interval_ms: float = DEFAULT_POLL_INTERVAL_MS,
        max_wait_ms: float = DEFAULT_MAX_WAIT_MS,
        now_ms: Callable[[], int] | None = None,
        sleep: Callable[[float], None] | None = None,
        probe_hook: Callable[[int, dict[str, Any]], None] | None = None,
        persist: bool = True,
        **aliases: Any,
    ) -> RollbackAuditCertificate:
        """Adjudicate concurrency and sign (or replay) the rollback order audit result.

        Accepts the stable rollback order id or a ``RollbackTicket`` as the first
        positional argument, plus the common keyword aliases
        (``rollback_order_id``/``rollback_id``/``rollback_ticket_id`` and
        ``settle_seconds``/``max_wait_seconds``).
        """
        # Normalize identifier aliases from alternate caller conventions.
        if ticket is None and order_id is not None and not isinstance(order_id, str):
            ticket = order_id
            order_id = None
        if isinstance(order_id, str) and order_id.startswith("rbk-") and not ticket_id:
            # A rollback ticket id passed positionally is resolved as the ticket anchor.
            ticket_id = order_id
            order_id = None
        order_id = order_id or aliases.get("rollback_order_id") or aliases.get("rollback_id") or aliases.get("audit_order_id")
        ticket_id = ticket_id or aliases.get("rollback_ticket_id") or aliases.get("audit_ticket_id")
        if "settle_seconds" in aliases and aliases["settle_seconds"] is not None:
            settle_ms = float(aliases["settle_seconds"]) * 1000.0
        if "max_wait_seconds" in aliases and aliases["max_wait_seconds"] is not None:
            max_wait_ms = float(aliases["max_wait_seconds"]) * 1000.0
        if "wait_for_quiescence" in aliases and not aliases["wait_for_quiescence"] and mode == ISSUANCE_MODE_AUTO:
            mode = ISSUANCE_MODE_SNAPSHOT
        if ticket is not None and getattr(ticket, "ticket_id", None):
            ticket_id = str(ticket.ticket_id)
        mode = mode if mode in {ISSUANCE_MODE_AUTO, ISSUANCE_MODE_QUIESCE, ISSUANCE_MODE_SNAPSHOT} else ISSUANCE_MODE_AUTO
        clock = now_ms if now_ms is not None else lambda: int(time.time() * 1000)
        started_at_ms = clock()

        # Resolve the existing rollback recovery record this audit is issued for.
        read_conn = self.ledger_db.connect()
        try:
            resolved_ticket = (
                ticket_id
                or resolve_order_ticket_id(read_conn, order_id)
                or find_latest_rollback_ticket_id(read_conn)
            )
            if not resolved_ticket:
                raise RollbackTargetError(
                    "No rollback recovery records found; execute a version rollback before "
                    "issuing its audit result."
                )
            transitions = load_rollback_boundary(read_conn, resolved_ticket)
            order_key = order_id or resolved_ticket

            existing_row = self._find_issuance_row(read_conn, order_key=order_key, ticket_id=resolved_ticket)
        finally:
            read_conn.close()

        if existing_row is not None:
            return self.certificate_from_row(existing_row, replayed=True)

        start_watermark = read_tombstone_watermark(self.ledger_db)

        observation: QuiescenceObservation | None = None
        stable_watermark = start_watermark
        if mode != ISSUANCE_MODE_SNAPSHOT:
            observation = wait_for_tombstone_quiescence(
                self.ledger_db,
                settle_ms=settle_ms,
                poll_interval_ms=poll_interval_ms,
                max_wait_ms=max_wait_ms,
                now_ms=now_ms,
                sleep=sleep,
                probe_hook=probe_hook,
            )
            stable_watermark = observation.watermark
            if observation.timed_out:
                # Defer rather than sign a result that cannot represent the final state.
                raise AuditQuiescenceTimeoutError(
                    order_key,
                    observation.watermark,
                    observation.waited_ms,
                    settle_ms,
                )

        if not persist:
            return self._build_certificate(
                order_key=order_key,
                ticket_id=resolved_ticket,
                transitions=transitions,
                mode=mode,
                started_at_ms=started_at_ms,
                issued_at_ms=clock(),
                start_watermark=start_watermark,
                stable_watermark=stable_watermark,
                observation=observation,
                settle_ms=settle_ms,
                poll_interval_ms=poll_interval_ms,
                persist=False,
            )

        try:
            return self._sign_certificate(
                order_key=order_key,
                ticket_id=resolved_ticket,
                transitions=transitions,
                mode=mode,
                started_at_ms=started_at_ms,
                clock=clock,
                start_watermark=start_watermark,
                stable_watermark=stable_watermark,
                observation=observation,
                settle_ms=settle_ms,
                poll_interval_ms=poll_interval_ms,
            )
        except _AlreadyIssued as already:
            return self.certificate_from_row(already.row, replayed=True)
        except sqlite3.IntegrityError:
            # A concurrent retry for the same order committed first; replay its result.
            replay_conn = self.ledger_db.connect()
            try:
                row = self._find_issuance_row(replay_conn, order_key=order_key, ticket_id=resolved_ticket)
            finally:
                replay_conn.close()
            if row is not None:
                return self.certificate_from_row(row, replayed=True)
            raise

    def get_issuance(
        self,
        *,
        order_id: str | None = None,
        ticket_id: str | None = None,
    ) -> RollbackAuditCertificate | None:
        """Return the persisted canonical certificate for an order/ticket, if any."""
        conn = self.ledger_db.connect()
        try:
            row = self._find_issuance_row(conn, order_key=order_id or "", ticket_id=ticket_id or "")
            if row is None:
                return None
            return self.certificate_from_row(row, replayed=True)
        finally:
            conn.close()

    def list_issuances(self, limit: int = 20) -> list[RollbackAuditCertificate]:
        """List persisted rollback audit certificates newest-first."""
        conn = self.ledger_db.connect()
        try:
            rows = conn.execute(
                """
                SELECT * FROM rollback_audit_issuances
                ORDER BY created_at_ms DESC, order_id ASC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
            return [self.certificate_from_row(row, replayed=True) for row in rows]
        finally:
            conn.close()

    # Primitive seams exposed for callers/tests that drive the protocol step by step.
    read_watermark = staticmethod(read_tombstone_watermark)
    wait_for_quiescence = staticmethod(wait_for_tombstone_quiescence)
    adjudicate = staticmethod(adjudicate_issuance)

    # ------------------------------------------------------------------ internals

    @staticmethod
    def _find_issuance_row(
        conn: sqlite3.Connection,
        *,
        order_key: str,
        ticket_id: str,
    ) -> sqlite3.Row | None:
        if order_key:
            row = conn.execute(
                "SELECT * FROM rollback_audit_issuances WHERE order_id = ?",
                (order_key,),
            ).fetchone()
            if row is not None:
                return row
        if ticket_id:
            return conn.execute(
                "SELECT * FROM rollback_audit_issuances WHERE ticket_id = ? "
                "ORDER BY created_at_ms DESC LIMIT 1",
                (ticket_id,),
            ).fetchone()
        return None

    @staticmethod
    def certificate_from_row(row: sqlite3.Row, *, replayed: bool) -> RollbackAuditCertificate:
        certificate = RollbackAuditCertificate.from_dict(json.loads(str(row["report_json"])))
        certificate.replayed = replayed
        return certificate

    def _sign_certificate(
        self,
        *,
        order_key: str,
        ticket_id: str,
        transitions: list[sqlite3.Row],
        mode: str,
        started_at_ms: int,
        clock: Callable[[], int],
        start_watermark: dict[str, Any],
        stable_watermark: dict[str, Any],
        observation: QuiescenceObservation | None,
        settle_ms: float,
        poll_interval_ms: float,
    ) -> RollbackAuditCertificate:
        with self.ledger_db.transaction(immediate=True) as conn:
            duplicate = self._find_issuance_row(conn, order_key=order_key, ticket_id=ticket_id)
            if duplicate is not None:
                raise _AlreadyIssued(duplicate)

            signing_watermark = read_tombstone_watermark(self.ledger_db, conn=conn)
            movement_revalidations = 0
            effective_stable = stable_watermark
            if signing_watermark != stable_watermark:
                # The write lock serializes all concurrent tombstone transactions; absorb
                # the commits that landed in the probe→lock gap into this exact boundary.
                movement_revalidations += 1
                effective_stable = signing_watermark

            certificate = self._build_certificate(
                order_key=order_key,
                ticket_id=ticket_id,
                transitions=transitions,
                mode=mode,
                started_at_ms=started_at_ms,
                issued_at_ms=clock(),
                start_watermark=start_watermark,
                stable_watermark=effective_stable,
                signing_watermark=signing_watermark,
                observation=observation,
                movement_revalidations=movement_revalidations,
                settle_ms=settle_ms,
                poll_interval_ms=poll_interval_ms,
                conn=conn,
                persist=True,
            )

            report_json = json.dumps(certificate.to_dict(), ensure_ascii=False, sort_keys=True)
            boundary_json = json.dumps(
                [
                    {
                        "transition_id": int(tr["transition_id"]),
                        "shard_key": str(tr["shard_key"]),
                        "from_generation_id": tr["from_generation_id"],
                        "to_generation_id": str(tr["to_generation_id"]),
                        "from_version": int(tr["from_version"]),
                        "to_version": int(tr["to_version"]),
                        "action": str(tr["action"]),
                        "actor": str(tr["actor"]),
                        "reason": str(tr["reason"]),
                        "ticket_id": tr["ticket_id"],
                        "created_at_ms": int(tr["created_at_ms"]),
                    }
                    for tr in transitions
                ],
                ensure_ascii=False,
                sort_keys=True,
            )
            decision = certificate.adjudication
            conn.execute(
                """
                INSERT INTO rollback_audit_issuances (
                    order_id, ticket_id, certificate_id, caliber, mode, verdict,
                    represents_final_state, coverage_complete, watermark_json, boundary_json,
                    report_checksum, passed, report_json, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    certificate.order_id,
                    certificate.ticket_id,
                    certificate.certificate_id,
                    certificate.caliber,
                    certificate.adjudication.mode,
                    decision.verdict,
                    1 if decision.represents_final_state else 0,
                    1 if certificate.coverage_complete else 0,
                    json.dumps(certificate.tombstone_watermark, ensure_ascii=False, sort_keys=True),
                    boundary_json,
                    certificate.report_checksum,
                    1 if certificate.passed else 0,
                    report_json,
                    certificate.issued_at_ms,
                ),
            )
            # Mirror the certificate into the generic audit ledger so /api/audit history
            # and the existing M7 audit queries see rollback-issued certificates too.
            conn.execute(
                """
                INSERT OR REPLACE INTO audit_records (
                    audit_id, created_at_ms, active_shard_count, zombie_count,
                    mismatch_count, passed, checksum, report_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    certificate.certificate_id,
                    certificate.issued_at_ms,
                    certificate.active_shard_count,
                    certificate.total_physical_zombies,
                    certificate.mismatch_count,
                    1 if certificate.passed else 0,
                    certificate.report_checksum,
                    report_json,
                ),
            )
            return certificate

    def _build_certificate(
        self,
        *,
        order_key: str,
        ticket_id: str,
        transitions: list[sqlite3.Row],
        mode: str,
        started_at_ms: int,
        issued_at_ms: int,
        start_watermark: dict[str, Any],
        stable_watermark: dict[str, Any],
        observation: QuiescenceObservation | None,
        settle_ms: float,
        poll_interval_ms: float,
        conn: sqlite3.Connection | None = None,
        signing_watermark: dict[str, Any] | None = None,
        movement_revalidations: int = 0,
        persist: bool = True,
    ) -> RollbackAuditCertificate:
        own_connection = conn is None
        active_conn = conn if conn is not None else self.ledger_db.connect()
        try:
            boundary_watermark = signing_watermark or read_tombstone_watermark(self.ledger_db, conn=active_conn)
            tombstone_entries = load_tombstone_entries(active_conn)

            bindings: list[RollbackVersionBinding] = []
            shard_checks: list[ShardIntegrityCheck] = []
            findings: list[AuditFinding] = []
            total_live_docs = 0
            total_zombies = 0
            all_bindings_matched = True

            for tr in transitions:
                shard_key = str(tr["shard_key"])
                target_generation = str(tr["to_generation_id"])
                target_version = int(tr["to_version"])
                transition_id = int(tr["transition_id"])

                target_gen_row = active_conn.execute(
                    """
                    SELECT manifest_checksum FROM shard_generations
                    WHERE shard_key = ? AND generation_id = ?
                    """,
                    (shard_key, target_generation),
                ).fetchone()
                target_checksum = str(target_gen_row["manifest_checksum"]) if target_gen_row else ""
                if target_gen_row is None:
                    findings.append(
                        AuditFinding(
                            severity="error",
                            code="rollback_target_generation_unregistered",
                            shard_key=shard_key,
                            message=(
                                f"Rollback recovery {ticket_id}->{transition_id} targets "
                                f"{shard_key}@{target_generation} which is no longer registered"
                            ),
                        )
                    )
                    all_bindings_matched = False

                pointer_row = active_conn.execute(
                    """
                    SELECT p.shard_key AS shard_key, p.generation_id AS generation_id,
                           p.pointer_version AS pointer_version,
                           p.manifest_checksum AS manifest_checksum,
                           p.updated_at_ms AS updated_at_ms, p.actor AS actor,
                           p.policy_tag AS policy_tag, g.manifest_path AS manifest_path,
                           g.batch_seq AS batch_seq, g.doc_count AS doc_count
                    FROM active_pointers p
                    JOIN shard_generations g
                      ON g.shard_key = p.shard_key AND g.generation_id = p.generation_id
                    WHERE p.shard_key = ?
                    """,
                    (shard_key,),
                ).fetchone()

                applicable_tombs = {
                    str(r["vin"]).upper()
                    for r in active_conn.execute(
                        """
                        SELECT vin FROM tombstone_ledger
                        WHERE status = 'active_tombstone' AND (shard_key = ? OR shard_key = '*')
                        """,
                        (shard_key,),
                    ).fetchall()
                }

                searchable_count = 0
                if pointer_row is not None:
                    region_bucket, price_band = shard_key.split("__", 1)
                    search_response = self.retriever.search(
                        FacetSearchQuery(
                            region_bucket=region_bucket,
                            price_band=price_band,
                            top_k=10000,
                        ),
                        use_cache=False,
                    )
                    if search_response.eval_summary is not None:
                        searchable_count = int(search_response.eval_summary.matched_count)

                if int(tr["from_version"]) + 1 != target_version:
                    findings.append(
                        AuditFinding(
                            severity="error",
                            code="rollback_version_lineage_broken",
                            shard_key=shard_key,
                            message=(
                                f"Rollback transition #{transition_id} for {shard_key} breaks "
                                f"version pairing: {int(tr['from_version'])} -> {target_version}"
                            ),
                        )
                    )
                    all_bindings_matched = False

                if pointer_row is None:
                    check = ShardIntegrityCheck(
                        shard_key=shard_key,
                        generation_id=target_generation,
                        pointer_version=target_version,
                        registered_doc_count=0,
                        manifest_doc_count=0,
                        searchable_doc_count=searchable_count,
                        physical_zombie_vins=(),
                        checksum_valid=False,
                        doc_count_consistent=False,
                    )
                    findings.append(
                        AuditFinding(
                            severity="error",
                            code="rollback_boundary_pointer_missing",
                            shard_key=shard_key,
                            message=f"No active pointer for rolled-back shard '{shard_key}'",
                        )
                    )
                    binding = RollbackVersionBinding(
                        shard_key=shard_key,
                        ticket_id=ticket_id,
                        transition_id=transition_id,
                        rollback_from_generation_id=tr["from_generation_id"],
                        rollback_to_generation_id=target_generation,
                        rollback_from_version=int(tr["from_version"]),
                        rollback_to_version=target_version,
                        target_manifest_checksum=target_checksum,
                        active_generation_id=None,
                        active_pointer_version=None,
                        active_manifest_checksum=None,
                        version_matches_rollback=False,
                        checksum_valid=False,
                        doc_count_consistent=False,
                        registered_doc_count=0,
                        manifest_doc_count=0,
                        searchable_doc_count=searchable_count,
                        physical_zombie_vins=(),
                        applicable_tombstone_vins=tuple(sorted(applicable_tombs)),
                    )
                    all_bindings_matched = False
                else:
                    pointer_state = ShardPointerState(
                        shard_key=str(pointer_row["shard_key"]),
                        generation_id=str(pointer_row["generation_id"]),
                        pointer_version=int(pointer_row["pointer_version"]),
                        manifest_checksum=str(pointer_row["manifest_checksum"]),
                        manifest_path=str(pointer_row["manifest_path"]),
                        batch_seq=int(pointer_row["batch_seq"]),
                        doc_count=int(pointer_row["doc_count"]),
                        updated_at_ms=int(pointer_row["updated_at_ms"]),
                        actor=str(pointer_row["actor"]),
                        policy_tag=str(pointer_row["policy_tag"]),
                    )
                    check, shard_findings = verify_single_shard(
                        pointer=pointer_state,
                        active_tombstone_vins=applicable_tombs,
                        searchable_doc_count=searchable_count,
                    )
                    findings.extend(shard_findings)

                    version_matches = (
                        str(pointer_row["generation_id"]) == target_generation
                        and int(pointer_row["pointer_version"]) == target_version
                        and str(pointer_row["manifest_checksum"]) == target_checksum
                    )
                    if not version_matches:
                        all_bindings_matched = False
                        findings.append(
                            AuditFinding(
                                severity="error",
                                code="rollback_version_binding_drift",
                                shard_key=shard_key,
                                message=(
                                    f"Live pointer {shard_key}@"
                                    f"{pointer_row['generation_id']}#v{pointer_row['pointer_version']} "
                                    f"does not match rollback recovery target "
                                    f"{target_generation}#v{target_version} for ticket {ticket_id}"
                                ),
                            )
                        )

                    binding = RollbackVersionBinding(
                        shard_key=shard_key,
                        ticket_id=ticket_id,
                        transition_id=transition_id,
                        rollback_from_generation_id=tr["from_generation_id"],
                        rollback_to_generation_id=target_generation,
                        rollback_from_version=int(tr["from_version"]),
                        rollback_to_version=target_version,
                        target_manifest_checksum=target_checksum,
                        active_generation_id=str(pointer_row["generation_id"]),
                        active_pointer_version=int(pointer_row["pointer_version"]),
                        active_manifest_checksum=str(pointer_row["manifest_checksum"]),
                        version_matches_rollback=version_matches,
                        checksum_valid=check.checksum_valid,
                        doc_count_consistent=check.doc_count_consistent,
                        registered_doc_count=check.registered_doc_count,
                        manifest_doc_count=check.manifest_doc_count,
                        searchable_doc_count=check.searchable_doc_count,
                        physical_zombie_vins=check.physical_zombie_vins,
                        applicable_tombstone_vins=tuple(sorted(applicable_tombs)),
                    )
                    total_live_docs += check.searchable_doc_count
                    total_zombies += len(check.physical_zombie_vins)

                bindings.append(binding)
                shard_checks.append(check)

            decision = adjudicate_issuance(
                mode=mode,
                start_watermark=start_watermark,
                stable_watermark=stable_watermark,
                signing_watermark=boundary_watermark,
                observation=observation,
                movement_revalidations=movement_revalidations,
                all_version_bindings_matched=all_bindings_matched,
                settle_ms=settle_ms,
                poll_interval_ms=poll_interval_ms,
            )

            mismatch_count = sum(
                1
                for finding in findings
                if finding.severity == "error" and finding.code != "unswept_zombie_listings"
            )
            integrity_passed = (
                len(bindings) > 0
                and all_bindings_matched
                and total_zombies == 0
                and mismatch_count == 0
            )

            certificate_seed = {
                "caliber": ROLLBACK_AUDIT_CALIBER,
                "order_id": order_key,
                "ticket_id": ticket_id,
                "mode": mode,
                "adjudication": decision.to_dict(),
                "version_bindings": [binding.to_dict() for binding in bindings],
                "tombstone_watermark": boundary_watermark,
                "tombstone_records": [entry.to_dict() for entry in tombstone_entries],
                "shard_checks": [check.to_dict() for check in shard_checks],
                "findings": [finding.to_dict() for finding in findings],
                "integrity_gate": {
                    "passed": integrity_passed,
                    "mismatch_count": mismatch_count,
                    "total_physical_zombies": total_zombies,
                    "total_live_docs": total_live_docs,
                },
            }
            report_checksum = canonical_digest(certificate_seed)
            certificate_id = f"rbau-{report_checksum[:12]}"

            return RollbackAuditCertificate(
                certificate_id=certificate_id,
                order_id=order_key,
                ticket_id=ticket_id,
                caliber=ROLLBACK_AUDIT_CALIBER,
                issued_at_ms=issued_at_ms,
                audit_started_at_ms=started_at_ms,
                adjudication=decision,
                version_bindings=bindings,
                tombstone_records=tombstone_entries,
                tombstone_watermark=boundary_watermark,
                shard_checks=shard_checks,
                findings=findings,
                active_shard_count=len(bindings),
                total_live_docs=total_live_docs,
                total_physical_zombies=total_zombies,
                mismatch_count=mismatch_count,
                coverage_complete=True,
                passed=integrity_passed,
                report_checksum=report_checksum,
                replayed=False,
            )
        finally:
            if own_connection:
                active_conn.close()


def issue_rollback_audit_certificate(
    ledger_db: ShardLedgerDB,
    **kwargs: Any,
) -> RollbackAuditCertificate:
    """Module-level convenience facade for :class:`RollbackAuditIssuer.issue`."""
    return RollbackAuditIssuer(ledger_db).issue(**kwargs)


# Descriptive aliases for callers that prefer the domain verb "audit a rollback".
issue_rollback_audit = issue_rollback_audit_certificate
audit_rollback_order = issue_rollback_audit_certificate
