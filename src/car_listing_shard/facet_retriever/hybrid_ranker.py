"""Heterogeneous text + numeric proximity rank fusion and empty-bucket safe evaluator."""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict
from typing import Any

from car_listing_shard.attr_shard_builder.contracts import ShardDocument, ShardGenerationManifest
from car_listing_shard.facet_retriever.contracts import (
    FacetSearchQuery,
    RankedListingHit,
    RetrievalEvalSummary,
)

QUERY_TOKEN_RE = re.compile(r"[^a-z0-9\u4e00-\u9fff]+")


def tokenize_query(text_query: str) -> list[str]:
    """Split user search keywords into normalized lowercase tokens."""
    return [tok for tok in QUERY_TOKEN_RE.split(text_query.lower().strip()) if tok]


def matches_hard_facets(doc: ShardDocument, query: FacetSearchQuery) -> bool:
    """Evaluate exact attribute and range predicates for a candidate listing."""
    if query.region_bucket and doc.region_bucket != query.region_bucket.strip().lower():
        return False
    if query.city and doc.city != query.city.strip().lower():
        return False
    if query.price_band and doc.price_band != query.price_band.strip().lower():
        return False
    if query.brand and doc.brand != query.brand.strip().lower():
        return False
    if query.fuel_type and doc.fuel_type != query.fuel_type.strip().lower():
        return False
    if query.gearbox and doc.gearbox != query.gearbox.strip().lower():
        return False
    if query.min_price_wan is not None and doc.price_wan < query.min_price_wan:
        return False
    if query.max_price_wan is not None and doc.price_wan > query.max_price_wan:
        return False
    if query.max_mileage_km is not None and doc.mileage_km > query.max_mileage_km:
        return False
    if query.min_model_year is not None and doc.model_year < query.min_model_year:
        return False
    return True


def compute_bm25_text_score(
    doc: ShardDocument,
    query_tokens: list[str],
    term_idf: dict[str, float],
    avg_doc_len: float,
    k1: float = 1.2,
    b: float = 0.75,
) -> float:
    """Compute BM25 text relevance for a candidate document within its shard."""
    if not query_tokens:
        return 0.0
    tf_counter = Counter(doc.tokens)
    doc_len = max(1.0, float(len(doc.tokens)))
    safe_avg_len = max(1.0, avg_doc_len)
    score = 0.0
    for token in query_tokens:
        tf = tf_counter.get(token, 0)
        if tf <= 0:
            continue
        idf = term_idf.get(token, 1.0)
        denom = tf + k1 * (1.0 - b + b * (doc_len / safe_avg_len))
        score += idf * ((tf * (k1 + 1.0)) / denom)
    return round(score, 6)


def compute_bounded_proximity(actual: float, target: float | None, scale: float) -> float:
    """Map numeric distance into bounded [0, 1] exponential proximity independent of raw units."""
    if target is None:
        return 1.0 / (1.0 + max(0.0, actual) / max(scale, 1e-6))
    delta = abs(actual - target)
    return math.exp(-delta / max(scale, 1e-6))


def rank_fuse_candidates(
    candidates: list[tuple[str, str, ShardDocument, ShardGenerationManifest]],
    query: FacetSearchQuery,
    weights: dict[str, float],
    rrf_k: int = 24,
) -> list[RankedListingHit]:
    """Fuse heterogeneous text BM25 and numeric proximity signals without raw scale distortion.

    Implements TRAP-50: instead of naively summing raw BM25 + (-mileage_km) + (-price_wan),
    we compute per-signal dense ranks over the candidate set and combine normalized
    Reciprocal Rank Fusion (RRF) with bounded [0, 1] proximity calibration.
    """
    if not candidates:
        return []

    query_tokens = tokenize_query(query.text_query)
    scored_rows: list[dict[str, Any]] = []

    for shard_key, gen_id, doc, manifest in candidates:
        bm25 = compute_bm25_text_score(
            doc=doc,
            query_tokens=query_tokens,
            term_idf=manifest.term_idf,
            avg_doc_len=manifest.numeric_profile.avg_doc_token_len,
        )
        # If explicit keywords were provided, require at least one lexical hit
        if query_tokens and bm25 <= 0.0:
            continue

        price_scale = max(manifest.numeric_profile.price_std_wan, 5.0)
        mileage_scale = max(manifest.numeric_profile.mileage_std_km, 25000.0)
        price_prox = compute_bounded_proximity(doc.price_wan, query.target_price_wan, price_scale)
        mileage_prox = compute_bounded_proximity(float(doc.mileage_km),
                                                 float(query.target_mileage_km) if query.target_mileage_km is not None else 0.0,
                                                 mileage_scale)
        age_years = max(0, query.reference_year - doc.model_year)
        age_fresh = math.exp(-age_years / 6.0)

        scored_rows.append(
            {
                "shard_key": shard_key,
                "generation_id": gen_id,
                "doc": doc,
                "bm25": bm25,
                "price_prox": price_prox,
                "mileage_prox": mileage_prox,
                "age_fresh": age_fresh,
            }
        )

    if not scored_rows:
        return []

    def assign_rrf_normalized(field_name: str) -> dict[str, float]:
        ordered = sorted(
            scored_rows,
            key=lambda row: (-float(row[field_name]), row["doc"].vin),
        )
        max_rrf = 1.0 / (rrf_k + 1)
        result: dict[str, float] = {}
        for rank_idx, row in enumerate(ordered, start=1):
            rrf_val = (1.0 / (rrf_k + rank_idx)) / max_rrf
            result[row["doc"].vin] = round(rrf_val, 6)
        return result

    text_rrf = assign_rrf_normalized("bm25")
    price_rrf = assign_rrf_normalized("price_prox")
    mileage_rrf = assign_rrf_normalized("mileage_prox")
    age_rrf = assign_rrf_normalized("age_fresh")

    w_text = float(weights.get("text_rrf", 0.42)) if query_tokens else 0.0
    w_price = float(weights.get("price_proximity", 0.24))
    w_mileage = float(weights.get("mileage_proximity", 0.20))
    w_age = float(weights.get("age_freshness", 0.14))
    w_sum = max(w_text + w_price + w_mileage + w_age, 1e-9)

    hits: list[RankedListingHit] = []
    for row in scored_rows:
        doc: ShardDocument = row["doc"]
        vin = doc.vin
        # Blend rank-calibrated RRF (70%) + bounded unit-free proximity (30%) for tie sensitivity
        c_text = text_rrf[vin] if query_tokens else 0.0
        c_price = 0.7 * price_rrf[vin] + 0.3 * float(row["price_prox"])
        c_mileage = 0.7 * mileage_rrf[vin] + 0.3 * float(row["mileage_prox"])
        c_age = 0.7 * age_rrf[vin] + 0.3 * float(row["age_fresh"])

        fused = (w_text * c_text + w_price * c_price + w_mileage * c_mileage + w_age * c_age) / w_sum
        hits.append(
            RankedListingHit(
                vin=vin,
                shard_key=row["shard_key"],
                generation_id=row["generation_id"],
                city=doc.city,
                region_bucket=doc.region_bucket,
                price_band=doc.price_band,
                brand=doc.brand,
                series=doc.series,
                trim=doc.trim,
                model_year=doc.model_year,
                mileage_km=doc.mileage_km,
                price_wan=doc.price_wan,
                fuel_type=doc.fuel_type,
                gearbox=doc.gearbox,
                fused_score=round(fused, 6),
                text_bm25_raw=round(float(row["bm25"]), 6),
                text_rrf_score=round(c_text, 6),
                price_proximity_score=round(c_price, 6),
                mileage_proximity_score=round(c_mileage, 6),
                age_freshness_score=round(c_age, 6),
            )
        )

    hits.sort(key=lambda h: (-h.fused_score, h.price_wan, h.mileage_km, h.vin))
    return hits


def evaluate_retrieval_safely(
    all_hits: list[RankedListingHit],
    returned_hits: list[RankedListingHit],
    total_scanned_docs: int,
    tombstone_filtered_count: int,
) -> RetrievalEvalSummary:
    """Compute zero-hit and empty-bucket safe search evaluation metrics.

    Implements TRAP-43: prevents division-by-zero and NaN averages when a facet combination
    returns zero matches or when all listings in a target shard were tombstoned/swept.
    """
    matched = len(all_hits)
    returned = len(returned_hits)
    band_density: dict[str, int] = defaultdict(int)
    for hit in all_hits:
        band_density[hit.price_band] += 1

    coverage = round(matched / total_scanned_docs, 6) if total_scanned_docs > 0 else 0.0

    if matched == 0:
        if total_scanned_docs == 0:
            reason = "no_active_documents_in_selected_shards"
        elif tombstone_filtered_count > 0:
            reason = "all_candidate_listings_tombstoned_or_filtered"
        else:
            reason = "zero_matches_for_query_filters"
        return RetrievalEvalSummary(
            total_scanned_docs=total_scanned_docs,
            tombstone_filtered_count=tombstone_filtered_count,
            matched_count=0,
            returned_count=0,
            is_empty_result=True,
            empty_reason=reason,
            coverage_ratio=0.0,
            avg_price_wan=None,
            avg_mileage_km=None,
            top_fused_score=None,
            price_band_density={},
        )

    avg_price = round(sum(h.price_wan for h in all_hits) / matched, 4)
    avg_mileage = round(sum(h.mileage_km for h in all_hits) / matched, 2)
    top_score = returned_hits[0].fused_score if returned_hits else all_hits[0].fused_score

    return RetrievalEvalSummary(
        total_scanned_docs=total_scanned_docs,
        tombstone_filtered_count=tombstone_filtered_count,
        matched_count=matched,
        returned_count=returned,
        is_empty_result=False,
        empty_reason=None,
        coverage_ratio=coverage,
        avg_price_wan=avg_price,
        avg_mileage_km=avg_mileage,
        top_fused_score=top_score,
        price_band_density=dict(sorted(band_density.items())),
    )
