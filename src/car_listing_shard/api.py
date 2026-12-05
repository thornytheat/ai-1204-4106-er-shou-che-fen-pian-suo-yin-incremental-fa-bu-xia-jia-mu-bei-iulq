"""Pure stdlib HTTP JSON API server and dispatch router for car_listing_shard."""

from __future__ import annotations

import argparse
import json
import os
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import (
    AuditQuiescenceTimeoutError,
    FeedValidationError,
    RollbackTargetError,
    ShardDomainError,
    ShardLedgerDB,
    StalePointerVersionError,
    load_topology_config,
)
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

ROUTE_SPEC = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness check and active shard summary"},
    {"method": "GET", "path": "/routes", "summary": "List available JSON API endpoints"},
    {"method": "POST", "path": "/api/publish", "summary": "Parse listing deltas, build shard generation, commit pointers"},
    {"method": "POST", "path": "/api/delist", "summary": "Write sold/delisted vehicle tombstones into SQLite WAL"},
    {"method": "POST", "path": "/api/sweep", "summary": "Physically vacuum tombstoned zombie listings from active shards"},
    {"method": "POST", "path": "/api/rollback", "summary": "Atomically roll back shards and invalidate query cache epoch"},
    {"method": "POST", "path": "/api/search", "summary": "Faceted hybrid search with RRF rank fusion and safe empty metrics"},
    {"method": "GET", "path": "/api/audit", "summary": "Cross-module shard integrity audit and zero-zombie verification"},
    {"method": "POST", "path": "/api/audit/rollback", "summary": "Issue the idempotent adjudicated audit certificate for one rollback order"},
    {"method": "GET", "path": "/api/audit/rollback", "summary": "Fetch the persisted rollback audit certificate by order_id/ticket_id"},
]

ROLLBACK_AUDIT_POST_PATHS = {
    "/api/audit/rollback",
    "/api/rollback/audit",
    "/api/audit/issue-rollback",
}
ROLLBACK_AUDIT_GET_PATHS = {
    "/api/audit/rollback",
    "/api/rollback/audit",
}


class ShardApiContext:
    """Long-lived service container shared across HTTP request threads."""

    def __init__(self, data_dir: Path | str, config_path: Path | str | None = None) -> None:
        self.data_dir = Path(data_dir)
        self.topology = load_topology_config(config_path)
        self.ledger = ShardLedgerDB(self.data_dir)
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.rollback = RollbackCoordinatorService(self.ledger)
        self.retriever = FacetRetrieverService(self.ledger, self.topology)
        self.auditor = ShardAuditTrailService(self.ledger)


def _optional_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def _optional_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    return int(val)


def dispatch_call(
    method: str,
    path: str,
    body: dict[str, Any] | None,
    query_params: dict[str, list[str]] | None,
    ctx: ShardApiContext,
) -> tuple[int, dict[str, Any]]:
    """Pure in-process API dispatcher enabling deterministic testing without sockets."""
    verb = method.upper()
    clean_path = path.rstrip("/") or "/"
    payload = body if isinstance(body, dict) else {}
    qparams = query_params or {}

    try:
        if verb == "GET" and clean_path == "/healthz":
            active = ctx.pointers.list_active_pointers()
            cache = ctx.rollback.current_cache_state()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "car_listing_shard",
                "active_shard_count": len(active),
                "cache_epoch": cache.cache_epoch,
                "policy_digest": cache.policy_digest,
            }

        if verb == "GET" and clean_path == "/routes":
            return HTTPStatus.OK, {
                "service": "car_listing_shard",
                "routes": ROUTE_SPEC,
            }

        if verb == "POST" and clean_path == "/api/publish":
            generation_id = str(payload.get("generation_id", "")).strip()
            if not generation_id:
                return HTTPStatus.BAD_REQUEST, {"error": "generation_id is required"}
            batch_seq = int(payload.get("batch_seq", 1))
            eval_ts_ms = _optional_int(payload.get("evaluation_ts_ms"))
            records_raw = payload.get("records")
            if not isinstance(records_raw, list):
                return HTTPStatus.BAD_REQUEST, {"error": "records must be a JSON list"}

            parsed = ctx.parser.parse_rows(records_raw, evaluation_ts_ms=eval_ts_ms)
            built = ctx.builder.build_generation(
                generation_id=generation_id,
                target_batch_seq=batch_seq,
                records=parsed.accepted_records,
                delist_vins=parsed.delist_vins,
                carry_forward_active=bool(payload.get("carry_forward_active", True)),
            )
            expected_versions = payload.get("expected_versions")
            committed = ctx.pointers.commit_build_result(
                build_result=built,
                expected_versions=expected_versions if isinstance(expected_versions, dict) else None,
                actor=str(payload.get("actor", "api_publisher")),
                policy_tag=str(payload.get("policy_tag", "standard")),
                reason=str(payload.get("reason", "api_incremental_publish")),
            )
            return HTTPStatus.OK, {
                "parse": parsed.to_dict(),
                "build": built.to_dict(),
                "commit": committed.to_dict(),
            }

        if verb == "POST" and clean_path == "/api/delist":
            items = payload.get("items")
            if not isinstance(items, list) or not items:
                return HTTPStatus.BAD_REQUEST, {"error": "items must be a non-empty list"}
            now_ms = int(time.time() * 1000)
            reqs = [
                TombstoneMarkRequest(
                    vin=str(item["vin"]).strip().upper(),
                    reason=str(item.get("reason", "sold")),
                    sold_at_ms=int(item.get("sold_at_ms", now_ms)),
                    shard_key=item.get("shard_key"),
                )
                for item in items
                if isinstance(item, dict) and item.get("vin")
            ]
            written = ctx.sweeper.mark_tombstones(reqs)
            return HTTPStatus.OK, {
                "marked_count": len(written),
                "tombstones": [t.to_dict() for t in written],
                "cache_state": ctx.rollback.current_cache_state().to_dict(),
            }

        if verb == "POST" and clean_path == "/api/sweep":
            shard_keys = payload.get("shard_keys")
            min_ratio = float(payload.get("min_zombie_ratio", 0.0))
            actor = str(payload.get("actor", "api_sweeper"))
            report = ctx.sweeper.sweep_active_shards(
                shard_keys=shard_keys if isinstance(shard_keys, list) else None,
                min_zombie_ratio=min_ratio,
                actor=actor,
            )
            return HTTPStatus.OK, report.to_dict()

        if verb == "POST" and clean_path == "/api/rollback":
            target_gen = payload.get("target_generation_id")
            shard_keys = payload.get("shard_keys")
            actor = str(payload.get("actor", "api_rollback"))
            reason = str(payload.get("reason", "api_triggered_rollback"))
            order_id = payload.get("order_id") or payload.get("rollback_order_id")
            ticket = ctx.rollback.rollback(
                target_generation_id=str(target_gen) if target_gen else None,
                shard_keys=shard_keys if isinstance(shard_keys, list) else None,
                actor=actor,
                reason=reason,
                order_id=str(order_id) if order_id else None,
            )
            return HTTPStatus.OK, ticket.to_dict()

        if clean_path == "/api/search" and verb in {"POST", "GET"}:
            src: dict[str, Any] = payload if verb == "POST" else {
                k: v[0] for k, v in qparams.items() if v
            }
            query = FacetSearchQuery(
                text_query=str(src.get("text_query", src.get("q", ""))),
                region_bucket=src.get("region_bucket") or src.get("region"),
                city=src.get("city"),
                price_band=src.get("price_band"),
                brand=src.get("brand"),
                fuel_type=src.get("fuel_type"),
                gearbox=src.get("gearbox"),
                min_price_wan=_optional_float(src.get("min_price_wan")),
                max_price_wan=_optional_float(src.get("max_price_wan")),
                target_price_wan=_optional_float(src.get("target_price_wan")),
                max_mileage_km=_optional_int(src.get("max_mileage_km")),
                target_mileage_km=_optional_int(src.get("target_mileage_km")),
                min_model_year=_optional_int(src.get("min_model_year")),
                top_k=int(src.get("top_k", 10)),
            )
            resp = ctx.retriever.search(query)
            return HTTPStatus.OK, resp.to_dict()

        if verb == "GET" and clean_path == "/api/audit":
            mode = (qparams.get("mode") or ["live"])[0]
            if mode == "history":
                return HTTPStatus.OK, {"records": ctx.auditor.list_audit_records()}
            report = ctx.auditor.run_audit(persist=True)
            return HTTPStatus.OK, report.to_dict()

        if verb == "POST" and clean_path in ROLLBACK_AUDIT_POST_PATHS:
            certificate = ctx.auditor.issue_rollback_audit(
                order_id=payload.get("order_id") or payload.get("rollback_order_id"),
                ticket_id=payload.get("ticket_id") or payload.get("rollback_ticket_id"),
                mode=str(payload.get("mode", "auto")),
                settle_ms=float(payload.get("settle_ms", 25.0)),
                poll_interval_ms=float(payload.get("poll_interval_ms", 5.0)),
                max_wait_ms=float(payload.get("max_wait_ms", 10000.0)),
            )
            return HTTPStatus.OK, certificate.to_dict()

        if verb == "GET" and clean_path in ROLLBACK_AUDIT_GET_PATHS:
            order_id = (qparams.get("order_id") or qparams.get("rollback_order_id") or [None])[0]
            ticket_id = (qparams.get("ticket_id") or qparams.get("rollback_ticket_id") or [None])[0]
            if not order_id and not ticket_id:
                return HTTPStatus.OK, {
                    "certificates": [cert.to_dict() for cert in ctx.auditor.list_rollback_audits()],
                }
            certificate = ctx.auditor.get_rollback_audit(order_id=order_id, ticket_id=ticket_id)
            if certificate is None:
                return HTTPStatus.NOT_FOUND, {
                    "error": "rollback_audit_not_found",
                    "detail": f"No issued rollback audit for order_id={order_id!r} ticket_id={ticket_id!r}",
                }
            return HTTPStatus.OK, certificate.to_dict()

        return HTTPStatus.NOT_FOUND, {"error": f"Route not found: {verb} {clean_path}"}

    except AuditQuiescenceTimeoutError as exc:
        return HTTPStatus.CONFLICT, {
            "error": "audit_quiescence_timeout",
            "detail": str(exc),
            "retryable": True,
            "order_id": exc.order_key,
            "watermark": exc.watermark,
        }
    except StalePointerVersionError as exc:
        return HTTPStatus.CONFLICT, {
            "error": "stale_pointer_version",
            "detail": str(exc),
            "shard_key": exc.shard_key,
            "expected_version": exc.expected_version,
            "actual_version": exc.actual_version,
        }
    except (FeedValidationError, RollbackTargetError, ValueError, KeyError) as exc:
        return HTTPStatus.BAD_REQUEST, {"error": type(exc).__name__, "detail": str(exc)}
    except ShardDomainError as exc:
        return HTTPStatus.UNPROCESSABLE_ENTITY, {"error": type(exc).__name__, "detail": str(exc)}


def create_server(host: str, port: int, data_dir: Path | str) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer bound to the shard API context."""
    ctx = ShardApiContext(data_dir=data_dir)

    class ShardRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _handle(self, method: str) -> None:
            parsed = urlparse(self.path)
            qparams = parse_qs(parsed.query)
            body: dict[str, Any] | None = None
            content_length = int(self.headers.get("Content-Length", "0") or "0")
            if content_length > 0:
                raw_bytes = self.rfile.read(content_length)
                try:
                    body = json.loads(raw_bytes.decode("utf-8"))
                except json.JSONDecodeError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON body: {exc}"})
                    return
            status_code, resp_payload = dispatch_call(method, parsed.path, body, qparams, ctx)
            self._send_json(status_code, resp_payload)

        def do_GET(self) -> None:  # noqa: N802
            self._handle("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._handle("POST")

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer((host, port), ShardRequestHandler)
    server.api_context = ctx  # type: ignore[attr-defined]
    return server


def main(argv: list[str] | None = None) -> int:
    """Run the ThreadingHTTPServer JSON API."""
    parser = argparse.ArgumentParser(description="car_listing_shard HTTP JSON API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--data-dir",
        default=os.environ.get("CAR_SHARD_DATA_DIR", "/tmp/car_listing_shard_runtime"),
    )
    args = parser.parse_args(argv)
    server = create_server(args.host, args.port, args.data_dir)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
