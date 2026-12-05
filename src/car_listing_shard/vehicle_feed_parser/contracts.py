"""Data contracts for vehicle feed parsing, arbitration, and validation."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ListingDeltaEvent:
    """Raw normalized delta event emitted by a dealer or inspection channel."""

    vin: str
    dealer_id: str
    source_channel: str
    city: str
    brand: str
    series: str
    trim: str
    model_year: int
    mileage_km: int
    price_wan: float
    gearbox: str
    fuel_type: str
    highlights: tuple[str, ...]
    batch_seq: int
    revision_seq: int
    event_ts_ms: int
    effective_from_ms: int
    effective_until_ms: int
    action: str = "upsert"

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["highlights"] = list(self.highlights)
        return payload


@dataclass(frozen=True)
class ListingRecord:
    """Arbitrated, active used-car listing ready for attribute shard indexing."""

    vin: str
    dealer_id: str
    source_channel: str
    source_priority: int
    city: str
    region_bucket: str
    price_band: str
    mileage_tier: str
    brand: str
    series: str
    trim: str
    model_year: int
    mileage_km: int
    price_wan: float
    gearbox: str
    fuel_type: str
    highlights: tuple[str, ...]
    batch_seq: int
    revision_seq: int
    event_ts_ms: int
    effective_from_ms: int
    effective_until_ms: int

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["highlights"] = list(self.highlights)
        return payload


@dataclass(frozen=True)
class ConflictDecision:
    """Audit trace recording how conflicting dealer updates for one VIN were arbitrated."""

    vin: str
    winner_dealer_id: str
    winner_channel: str
    winner_priority: int
    superseded_dealers: tuple[str, ...]
    candidate_count: int
    arbitration_rule: str

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["superseded_dealers"] = list(self.superseded_dealers)
        return payload


@dataclass(frozen=True)
class RejectedFeedRow:
    """Diagnostic entry for malformed, expired, or invalid-interval feed records."""

    row_index: int
    vin: str
    reason_code: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class FeedParseReport:
    """Complete output of parsing and arbitrating a listing delta batch."""

    evaluation_ts_ms: int
    total_input_rows: int
    accepted_records: list[ListingRecord] = field(default_factory=list)
    delist_vins: list[str] = field(default_factory=list)
    conflicts: list[ConflictDecision] = field(default_factory=list)
    rejected_rows: list[RejectedFeedRow] = field(default_factory=list)
    expired_window_count: int = 0
    future_window_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "evaluation_ts_ms": self.evaluation_ts_ms,
            "total_input_rows": self.total_input_rows,
            "accepted_count": len(self.accepted_records),
            "delist_count": len(self.delist_vins),
            "conflict_count": len(self.conflicts),
            "rejected_count": len(self.rejected_rows),
            "expired_window_count": self.expired_window_count,
            "future_window_count": self.future_window_count,
            "accepted_records": [rec.to_dict() for rec in self.accepted_records],
            "delist_vins": list(self.delist_vins),
            "conflicts": [c.to_dict() for c in self.conflicts],
            "rejected_rows": [r.to_dict() for r in self.rejected_rows],
        }
