"""Data contracts for faceted vehicle retrieval, hybrid rank fusion, and safe metrics."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class FacetSearchQuery:
    """Structured search query combining keywords, hard facets, and numeric targets."""

    text_query: str = ""
    region_bucket: str | None = None
    city: str | None = None
    price_band: str | None = None
    brand: str | None = None
    fuel_type: str | None = None
    gearbox: str | None = None
    max_price_wan: float | None = None
    min_price_wan: float | None = None
    target_price_wan: float | None = None
    max_mileage_km: int | None = None
    target_mileage_km: int | None = None
    min_model_year: int | None = None
    top_k: int = 10
    reference_year: int = 2026

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RankedListingHit:
    """One ranked used-car search result with calibrated per-channel score breakdown."""

    vin: str
    shard_key: str
    generation_id: str
    city: str
    region_bucket: str
    price_band: str
    brand: str
    series: str
    trim: str
    model_year: int
    mileage_km: int
    price_wan: float
    fuel_type: str
    gearbox: str
    fused_score: float
    text_bm25_raw: float
    text_rrf_score: float
    price_proximity_score: float
    mileage_proximity_score: float
    age_freshness_score: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RetrievalEvalSummary:
    """Zero-hit / empty-bucket safe metric report for a search query (TRAP-43)."""

    total_scanned_docs: int
    tombstone_filtered_count: int
    matched_count: int
    returned_count: int
    is_empty_result: bool
    empty_reason: str | None
    coverage_ratio: float
    avg_price_wan: float | None
    avg_mileage_km: float | None
    top_fused_score: float | None
    price_band_density: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class SearchResponse:
    """Full response returned by FacetRetrieverService."""

    cache_epoch: int
    policy_digest: str
    cache_hit: bool
    queried_shards: list[str] = field(default_factory=list)
    hits: list[RankedListingHit] = field(default_factory=list)
    facets: dict[str, dict[str, int]] = field(default_factory=dict)
    eval_summary: RetrievalEvalSummary | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_epoch": self.cache_epoch,
            "policy_digest": self.policy_digest,
            "cache_hit": self.cache_hit,
            "queried_shards": list(self.queried_shards),
            "hit_count": len(self.hits),
            "hits": [h.to_dict() for h in self.hits],
            "facets": self.facets,
            "eval_summary": self.eval_summary.to_dict() if self.eval_summary else None,
        }
