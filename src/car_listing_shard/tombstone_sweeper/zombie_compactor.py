"""Physical shard segment compaction and zombie listing elimination logic."""

from __future__ import annotations

import math
from collections import defaultdict

from car_listing_shard.attr_shard_builder.contracts import (
    ShardDocument,
    ShardGenerationManifest,
    ShardNumericProfile,
)
from car_listing_shard.core.shard_ledger_db import canonical_digest


def detect_zombie_vins_in_manifest(
    manifest: ShardGenerationManifest,
    active_tombstone_vins: set[str],
) -> list[str]:
    """Identify vehicles still physically present in a shard despite active tombstones."""
    if not active_tombstone_vins:
        return []
    present = set(manifest.documents.keys())
    return sorted(present & active_tombstone_vins)


def compute_zombie_ratio(doc_count: int, zombie_count: int) -> float:
    """Safely compute fraction of zombie documents in a shard segment."""
    if doc_count <= 0:
        return 0.0
    return round(zombie_count / doc_count, 6)


def rebuild_postings_without_zombies(
    surviving_docs: dict[str, ShardDocument],
) -> tuple[dict[str, list[str]], dict[str, float], dict[str, dict[str, int]], ShardNumericProfile]:
    """Recompute inverted postings, IDF weights, facets, and numeric profile after vacuum purge."""
    postings: dict[str, set[str]] = defaultdict(set)
    brand_counts: dict[str, int] = defaultdict(int)
    city_counts: dict[str, int] = defaultdict(int)
    fuel_counts: dict[str, int] = defaultdict(int)
    gear_counts: dict[str, int] = defaultdict(int)
    tier_counts: dict[str, int] = defaultdict(int)

    prices: list[float] = []
    mileages: list[float] = []
    token_lengths: list[float] = []

    for vin, doc in sorted(surviving_docs.items()):
        for tok in set(doc.tokens):
            postings[tok].add(vin)
        brand_counts[doc.brand] += 1
        city_counts[doc.city] += 1
        fuel_counts[doc.fuel_type] += 1
        gear_counts[doc.gearbox] += 1
        tier_counts[doc.mileage_tier] += 1
        prices.append(doc.price_wan)
        mileages.append(float(doc.mileage_km))
        token_lengths.append(float(len(doc.tokens)))

    n_docs = len(surviving_docs)
    clean_postings: dict[str, list[str]] = {}
    clean_idf: dict[str, float] = {}
    for term in sorted(postings):
        vins = sorted(postings[term])
        clean_postings[term] = vins
        clean_idf[term] = round(math.log((n_docs + 1.0) / (len(vins) + 1.0)) + 1.0, 6)

    facets = {
        "brand": dict(sorted(brand_counts.items())),
        "city": dict(sorted(city_counts.items())),
        "fuel_type": dict(sorted(fuel_counts.items())),
        "gearbox": dict(sorted(gear_counts.items())),
        "mileage_tier": dict(sorted(tier_counts.items())),
    }

    if n_docs == 0:
        profile = ShardNumericProfile(
            doc_count=0,
            price_mean_wan=0.0,
            price_std_wan=0.0,
            mileage_mean_km=0.0,
            mileage_std_km=0.0,
            avg_doc_token_len=0.0,
        )
    else:
        p_mean = sum(prices) / n_docs
        m_mean = sum(mileages) / n_docs
        l_mean = sum(token_lengths) / n_docs
        p_std = math.sqrt(sum((p - p_mean) ** 2 for p in prices) / n_docs)
        m_std = math.sqrt(sum((m - m_mean) ** 2 for m in mileages) / n_docs)
        profile = ShardNumericProfile(
            doc_count=n_docs,
            price_mean_wan=round(p_mean, 4),
            price_std_wan=round(p_std, 4),
            mileage_mean_km=round(m_mean, 2),
            mileage_std_km=round(m_std, 2),
            avg_doc_token_len=round(l_mean, 4),
        )

    return clean_postings, clean_idf, facets, profile


def compact_manifest_physically(
    source_manifest: ShardGenerationManifest,
    compacted_generation_id: str,
    purge_vins: set[str],
) -> tuple[ShardGenerationManifest, list[str]]:
    """Produce a vacuum-compacted shard manifest with all tombstoned VINs physically excised."""
    actually_purged = sorted(vin for vin in source_manifest.documents if vin in purge_vins)
    surviving_docs = {
        vin: doc
        for vin, doc in sorted(source_manifest.documents.items())
        if vin not in purge_vins
    }
    postings, term_idf, facets, profile = rebuild_postings_without_zombies(surviving_docs)

    checksum_body = {
        "shard_key": source_manifest.shard_key,
        "generation_id": compacted_generation_id,
        "batch_seq": source_manifest.batch_seq,
        "documents": {vin: doc.to_dict() for vin, doc in surviving_docs.items()},
        "term_idf": term_idf,
        "tombstoned_vins": [],
    }
    new_checksum = canonical_digest(checksum_body)

    compacted = ShardGenerationManifest(
        shard_key=source_manifest.shard_key,
        generation_id=compacted_generation_id,
        batch_seq=source_manifest.batch_seq,
        region_bucket=source_manifest.region_bucket,
        price_band=source_manifest.price_band,
        documents=surviving_docs,
        inverted_index=postings,
        term_idf=term_idf,
        facet_counts=facets,
        numeric_profile=profile,
        tombstoned_vins=(),
        manifest_checksum=new_checksum,
    )
    return compacted, actually_purged
