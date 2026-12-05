"""Core VIN delta validation, half-open validity interval checks, and dealer arbitration."""

from __future__ import annotations

import re
from typing import Any

from car_listing_shard.vehicle_feed_parser.contracts import (
    ConflictDecision,
    ListingDeltaEvent,
    ListingRecord,
    RejectedFeedRow,
)

VIN_PATTERN = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")
VALID_ACTIONS = {"upsert", "delist"}
VALID_GEARBOXES = {"auto", "manual", "dct", "cvt", "ev_single"}
VALID_FUELS = {"petrol", "hybrid", "phev", "ev", "diesel"}


def build_city_region_map(topology: dict[str, Any]) -> dict[str, str]:
    """Invert topology region definitions into a fast lowercase city -> region map."""
    city_map: dict[str, str] = {}
    for region_name, cities in topology.get("regions", {}).items():
        for city in cities:
            city_map[str(city).strip().lower()] = str(region_name).strip().lower()
    return city_map


def classify_price_band(price_wan: float, topology: dict[str, Any]) -> str:
    """Assign vehicle price (10k CNY) to its half-open configured price band [min, max)."""
    bands = topology.get("price_bands", [])
    for band in bands:
        low = float(band["min_wan"])
        high = float(band["max_wan"])
        if low <= price_wan < high:
            return str(band["band_id"])
    return str(bands[-1]["band_id"]) if bands else "unbanded"


def classify_mileage_tier(mileage_km: int, topology: dict[str, Any]) -> str:
    """Assign vehicle odometer reading in km into configured mileage buckets."""
    tiers = topology.get("mileage_tiers", [])
    for tier in tiers:
        if mileage_km < int(tier["max_km"]):
            return str(tier["tier_id"])
    return str(tiers[-1]["tier_id"]) if tiers else "high"


def is_interval_active(effective_from_ms: int, effective_until_ms: int, eval_ts_ms: int) -> tuple[bool, str]:
    """Evaluate strict half-open listing validity interval [effective_from_ms, effective_until_ms).

    Implements TRAP-23: exact end boundary `eval_ts_ms == effective_until_ms` is excluded so
    adjacent dealer shift windows `[t0, t1)` and `[t1, t2)` never overlap or duplicate a VIN.
    """
    if effective_until_ms <= effective_from_ms:
        return False, "invalid_interval_bounds"
    if eval_ts_ms < effective_from_ms:
        return False, "not_yet_effective"
    if eval_ts_ms >= effective_until_ms:
        return False, "expired_at_or_past_end"
    return True, "active"


def normalize_raw_delta(
    raw: dict[str, Any],
    row_index: int,
    city_region_map: dict[str, str],
    source_priority_map: dict[str, int],
) -> tuple[ListingDeltaEvent | None, RejectedFeedRow | None]:
    """Validate and coerce one raw JSON record into a typed ListingDeltaEvent."""
    vin = str(raw.get("vin", "")).strip().upper()
    if not VIN_PATTERN.match(vin):
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin or "UNKNOWN",
            reason_code="invalid_vin",
            detail="VIN must be 17 valid alphanumeric characters excluding I/O/Q",
        )

    action = str(raw.get("action", "upsert")).strip().lower()
    if action not in VALID_ACTIONS:
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin,
            reason_code="unsupported_action",
            detail=f"Action '{action}' is not in {sorted(VALID_ACTIONS)}",
        )

    channel = str(raw.get("source_channel", "")).strip().lower()
    if channel not in source_priority_map:
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin,
            reason_code="unknown_source_channel",
            detail=f"Source channel '{channel}' is not registered in topology priority rules",
        )

    city = str(raw.get("city", "")).strip().lower()
    if city not in city_region_map:
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin,
            reason_code="unmapped_city",
            detail=f"City '{city}' does not map to any configured national region shard",
        )

    try:
        model_year = int(raw.get("model_year", 0))
        mileage_km = int(raw.get("mileage_km", -1))
        price_wan = round(float(raw.get("price_wan", -1.0)), 2)
        batch_seq = int(raw.get("batch_seq", 0))
        revision_seq = int(raw.get("revision_seq", 0))
        event_ts_ms = int(raw.get("event_ts_ms", 0))
        effective_from_ms = int(raw.get("effective_from_ms", 0))
        effective_until_ms = int(raw.get("effective_until_ms", 0))
    except (TypeError, ValueError) as exc:
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin,
            reason_code="numeric_coercion_error",
            detail=f"Malformed numeric attribute: {exc}",
        )

    if effective_until_ms <= effective_from_ms:
        return None, RejectedFeedRow(
            row_index=row_index,
            vin=vin,
            reason_code="invalid_half_open_window",
            detail=f"Interval [{effective_from_ms}, {effective_until_ms}) must satisfy start < end",
        )

    if action == "upsert":
        if model_year < 1998 or model_year > 2027:
            return None, RejectedFeedRow(
                row_index=row_index,
                vin=vin,
                reason_code="out_of_range_model_year",
                detail=f"model_year={model_year} outside [1998, 2027]",
            )
        if mileage_km < 0 or mileage_km > 800000:
            return None, RejectedFeedRow(
                row_index=row_index,
                vin=vin,
                reason_code="out_of_range_mileage",
                detail=f"mileage_km={mileage_km} outside [0, 800000]",
            )
        if price_wan <= 0.2 or price_wan > 500.0:
            return None, RejectedFeedRow(
                row_index=row_index,
                vin=vin,
                reason_code="out_of_range_price",
                detail=f"price_wan={price_wan} outside (0.2, 500.0]",
            )

    gearbox = str(raw.get("gearbox", "auto")).strip().lower()
    if gearbox not in VALID_GEARBOXES:
        gearbox = "auto"

    fuel_type = str(raw.get("fuel_type", "petrol")).strip().lower()
    if fuel_type not in VALID_FUELS:
        fuel_type = "petrol"

    raw_highlights = raw.get("highlights") or []
    highlights = tuple(str(tag).strip().lower() for tag in raw_highlights if str(tag).strip())

    event = ListingDeltaEvent(
        vin=vin,
        dealer_id=str(raw.get("dealer_id", "unknown_dealer")).strip(),
        source_channel=channel,
        city=city,
        brand=str(raw.get("brand", "")).strip().lower(),
        series=str(raw.get("series", "")).strip().lower(),
        trim=str(raw.get("trim", "")).strip().lower(),
        model_year=model_year,
        mileage_km=mileage_km,
        price_wan=price_wan,
        gearbox=gearbox,
        fuel_type=fuel_type,
        highlights=highlights,
        batch_seq=batch_seq,
        revision_seq=revision_seq,
        event_ts_ms=event_ts_ms,
        effective_from_ms=effective_from_ms,
        effective_until_ms=effective_until_ms,
        action=action,
    )
    return event, None


def arbitrate_vin_candidates(
    vin: str,
    candidates: list[ListingDeltaEvent],
    topology: dict[str, Any],
    city_region_map: dict[str, str],
) -> tuple[ListingRecord | None, str | None, ConflictDecision | None]:
    """Arbitrate conflicting dealer deltas for the same VIN using deterministic priority rules.

    Implements TRAP-19: instead of arbitrary arrival-order overwrite, rank candidates by:
      1) source_channel authority priority (`certified_inspection > official_4s > direct_franchise > broker_agg`)
      2) action precedence on identical authority tier (`delist` beats stale `upsert` at same/newer ts)
      3) event_ts_ms (newer timestamp)
      4) revision_seq (higher dealer revision)
      5) lexicographical dealer_id tie-breaker for full determinism.
    """
    priority_map = topology.get("source_priority", {})

    def rank_key(ev: ListingDeltaEvent) -> tuple[int, int, int, int, str]:
        source_rank = int(priority_map.get(ev.source_channel, 0))
        delist_tie = 1 if ev.action == "delist" else 0
        return (source_rank, ev.event_ts_ms, delist_tie, ev.revision_seq, ev.dealer_id)

    ordered = sorted(candidates, key=rank_key, reverse=True)
    winner = ordered[0]
    winner_priority = int(priority_map.get(winner.source_channel, 0))

    decision: ConflictDecision | None = None
    if len(ordered) > 1:
        superseded = tuple(f"{ev.dealer_id}:{ev.source_channel}" for ev in ordered[1:])
        decision = ConflictDecision(
            vin=vin,
            winner_dealer_id=winner.dealer_id,
            winner_channel=winner.source_channel,
            winner_priority=winner_priority,
            superseded_dealers=superseded,
            candidate_count=len(ordered),
            arbitration_rule="source_priority_then_event_ts_then_revision",
        )

    if winner.action == "delist":
        return None, vin, decision

    region_bucket = city_region_map[winner.city]
    price_band = classify_price_band(winner.price_wan, topology)
    mileage_tier = classify_mileage_tier(winner.mileage_km, topology)

    record = ListingRecord(
        vin=winner.vin,
        dealer_id=winner.dealer_id,
        source_channel=winner.source_channel,
        source_priority=winner_priority,
        city=winner.city,
        region_bucket=region_bucket,
        price_band=price_band,
        mileage_tier=mileage_tier,
        brand=winner.brand,
        series=winner.series,
        trim=winner.trim,
        model_year=winner.model_year,
        mileage_km=winner.mileage_km,
        price_wan=winner.price_wan,
        gearbox=winner.gearbox,
        fuel_type=winner.fuel_type,
        highlights=winner.highlights,
        batch_seq=winner.batch_seq,
        revision_seq=winner.revision_seq,
        event_ts_ms=winner.event_ts_ms,
        effective_from_ms=winner.effective_from_ms,
        effective_until_ms=winner.effective_until_ms,
    )
    return record, None, decision
