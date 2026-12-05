"""Service facade for parsing used-car listing delta feeds."""

from __future__ import annotations

import json
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

from car_listing_shard.core.shard_ledger_db import FeedValidationError, load_topology_config
from car_listing_shard.vehicle_feed_parser.contracts import FeedParseReport, ListingDeltaEvent
from car_listing_shard.vehicle_feed_parser.delta_arbitrator import (
    arbitrate_vin_candidates,
    build_city_region_map,
    is_interval_active,
    normalize_raw_delta,
)


class VehicleFeedParserService:
    """Parses JSON/JSONL dealer feeds, enforces half-open windows, and arbitrates conflicts."""

    def __init__(self, topology: dict[str, Any] | None = None) -> None:
        self.topology = topology if topology is not None else load_topology_config()
        self.city_region_map = build_city_region_map(self.topology)
        self.source_priority_map: dict[str, int] = {
            str(k).lower(): int(v) for k, v in self.topology.get("source_priority", {}).items()
        }

    def load_jsonl_rows(self, feed_path: Path | str) -> list[dict[str, Any]]:
        """Read newline-delimited JSON delta feed from disk."""
        path = Path(feed_path)
        if not path.is_file():
            raise FeedValidationError(f"Listing feed file not found: {path}")
        rows: list[dict[str, Any]] = []
        with path.open("r", encoding="utf-8") as handle:
            for lineno, raw_line in enumerate(handle, start=1):
                text = raw_line.strip()
                if not text:
                    continue
                try:
                    parsed = json.loads(text)
                except json.JSONDecodeError as exc:
                    raise FeedValidationError(f"Invalid JSON on line {lineno} of {path}: {exc}") from exc
                if not isinstance(parsed, dict):
                    raise FeedValidationError(f"Expected JSON object on line {lineno} of {path}")
                rows.append(parsed)
        return rows

    def parse_feed_file(
        self,
        feed_path: Path | str,
        evaluation_ts_ms: int | None = None,
    ) -> FeedParseReport:
        """Load and parse a JSONL delta feed file at a given evaluation timestamp."""
        rows = self.load_jsonl_rows(feed_path)
        return self.parse_rows(rows, evaluation_ts_ms=evaluation_ts_ms)

    def parse_rows(
        self,
        raw_rows: list[dict[str, Any]],
        evaluation_ts_ms: int | None = None,
    ) -> FeedParseReport:
        """Validate raw dealer rows, filter half-open validity intervals, and arbitrate conflicts."""
        eval_ts = evaluation_ts_ms if evaluation_ts_ms is not None else int(time.time() * 1000)
        report = FeedParseReport(evaluation_ts_ms=eval_ts, total_input_rows=len(raw_rows))
        grouped: dict[str, list[ListingDeltaEvent]] = defaultdict(list)

        for idx, raw in enumerate(raw_rows):
            if not isinstance(raw, dict):
                continue
            event, rejected = normalize_raw_delta(
                raw=raw,
                row_index=idx,
                city_region_map=self.city_region_map,
                source_priority_map=self.source_priority_map,
            )
            if rejected is not None:
                report.rejected_rows.append(rejected)
                continue
            assert event is not None
            active, status = is_interval_active(
                effective_from_ms=event.effective_from_ms,
                effective_until_ms=event.effective_until_ms,
                eval_ts_ms=eval_ts,
            )
            if not active:
                if status == "expired_at_or_past_end":
                    report.expired_window_count += 1
                elif status == "not_yet_effective":
                    report.future_window_count += 1
                continue
            grouped[event.vin].append(event)

        for vin in sorted(grouped):
            record, delist_vin, decision = arbitrate_vin_candidates(
                vin=vin,
                candidates=grouped[vin],
                topology=self.topology,
                city_region_map=self.city_region_map,
            )
            if decision is not None:
                report.conflicts.append(decision)
            if delist_vin is not None:
                report.delist_vins.append(delist_vin)
            elif record is not None:
                report.accepted_records.append(record)

        return report
