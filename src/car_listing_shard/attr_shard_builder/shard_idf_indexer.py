"""Leak-free regional + price-band attribute shard indexer and IDF calculator."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from typing import Iterable

from car_listing_shard.attr_shard_builder.contracts import (
    ShardDocument,
    ShardGenerationManifest,
    ShardNumericProfile,
)
from car_listing_shard.core.shard_ledger_db import canonical_digest
from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord

TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9\u4e00-\u9fff]+")


def make_shard_key(region_bucket: str, price_band: str) -> str:
    """Form deterministic composite key for region x price_band shard."""
    return f"{region_bucket.strip().lower()}__{price_band.strip().lower()}"


def extract_listing_tokens(record: ListingRecord) -> tuple[str, ...]:
    """Tokenize searchable attributes of a used-car listing into normalized terms."""
    raw_fields = [
        record.brand,
        record.series,
        record.trim,
        record.city,
        record.region_bucket,
        record.price_band,
        record.mileage_tier,
        record.gearbox,
        record.fuel_type,
        f"y{record.model_year}",
        *record.highlights,
    ]
    tokens: list[str] = []
    for piece in raw_fields:
        for part in TOKEN_SPLIT_RE.split(str(piece).lower()):
            if part:
                tokens.append(part)
    # Add explicit structured attribute prefixes for faceted term precision
    tokens.extend([
        f"brand:{record.brand}",
        f"fuel:{record.fuel_type}",
        f"gear:{record.gearbox}",
        f"city:{record.city}",
        f"tier:{record.mileage_tier}",
    ])
    return tuple(tokens)


def record_to_shard_doc(record: ListingRecord) -> ShardDocument:
    """Convert an arbitrated ListingRecord into an indexable ShardDocument."""
    return ShardDocument(
        vin=record.vin,
        dealer_id=record.dealer_id,
        source_channel=record.source_channel,
        city=record.city,
        region_bucket=record.region_bucket,
        price_band=record.price_band,
        mileage_tier=record.mileage_tier,
        brand=record.brand,
        series=record.series,
        trim=record.trim,
        model_year=record.model_year,
        mileage_km=record.mileage_km,
        price_wan=record.price_wan,
        gearbox=record.gearbox,
        fuel_type=record.fuel_type,
        highlights=record.highlights,
        batch_seq=record.batch_seq,
        revision_seq=record.revision_seq,
        event_ts_ms=record.event_ts_ms,
        tokens=extract_listing_tokens(record),
    )


def partition_records_without_future_leakage(
    records: Iterable[ListingRecord],
    target_batch_seq: int,
) -> tuple[dict[str, list[ShardDocument]], list[str]]:
    """Filter records strictly by batch_seq <= target_batch_seq and group by shard_key.

    Implements TRAP-42: prevents future incremental batches from leaking into current
    generation IDF tables, facet counts, or price/mileage summary statistics.
    """
    grouped: dict[str, list[ShardDocument]] = defaultdict(list)
    skipped_future_vins: list[str] = []
    for rec in records:
        if rec.batch_seq > target_batch_seq:
            skipped_future_vins.append(rec.vin)
            continue
        shard_key = make_shard_key(rec.region_bucket, rec.price_band)
        grouped[shard_key].append(record_to_shard_doc(rec))
    return grouped, sorted(skipped_future_vins)


def compute_shard_numeric_profile(docs: dict[str, ShardDocument]) -> ShardNumericProfile:
    """Compute point-in-time price, mileage, and token-length distribution for one shard."""
    doc_count = len(docs)
    if doc_count == 0:
        return ShardNumericProfile(
            doc_count=0,
            price_mean_wan=0.0,
            price_std_wan=0.0,
            mileage_mean_km=0.0,
            mileage_std_km=0.0,
            avg_doc_token_len=0.0,
        )

    prices = [doc.price_wan for doc in docs.values()]
    mileages = [float(doc.mileage_km) for doc in docs.values()]
    token_lens = [float(len(doc.tokens)) for doc in docs.values()]

    price_mean = sum(prices) / doc_count
    mileage_mean = sum(mileages) / doc_count
    avg_len = sum(token_lens) / doc_count

    price_var = sum((p - price_mean) ** 2 for p in prices) / doc_count
    mileage_var = sum((m - mileage_mean) ** 2 for m in mileages) / doc_count

    return ShardNumericProfile(
        doc_count=doc_count,
        price_mean_wan=round(price_mean, 4),
        price_std_wan=round(math.sqrt(price_var), 4),
        mileage_mean_km=round(mileage_mean, 2),
        mileage_std_km=round(math.sqrt(mileage_var), 2),
        avg_doc_token_len=round(avg_len, 4),
    )


def compute_inverted_index_and_idf(
    docs: dict[str, ShardDocument],
) -> tuple[dict[str, list[str]], dict[str, float], dict[str, dict[str, int]]]:
    """Build deterministic postings lists, smoothed IDF table, and attribute facet counts.

    All IDF weights depend strictly on `docs` present in this shard snapshot (<= batch_seq),
    ensuring point-in-time reproducibility and zero future-batch leakage (TRAP-42).
    """
    postings: dict[str, set[str]] = defaultdict(set)
    facets: dict[str, dict[str, int]] = {
        "brand": defaultdict(int),
        "city": defaultdict(int),
        "fuel_type": defaultdict(int),
        "gearbox": defaultdict(int),
        "mileage_tier": defaultdict(int),
    }

    for vin, doc in docs.items():
        for token in set(doc.tokens):
            postings[token].add(vin)
        facets["brand"][doc.brand] += 1
        facets["city"][doc.city] += 1
        facets["fuel_type"][doc.fuel_type] += 1
        facets["gearbox"][doc.gearbox] += 1
        facets["mileage_tier"][doc.mileage_tier] += 1

    total_docs = len(docs)
    inverted_index: dict[str, list[str]] = {}
    term_idf: dict[str, float] = {}
    for term in sorted(postings):
        sorted_vins = sorted(postings[term])
        inverted_index[term] = sorted_vins
        df = len(sorted_vins)
        # Smooth BM25-style IDF strictly within current generation doc_count
        idf_val = math.log((total_docs + 1.0) / (df + 1.0)) + 1.0
        term_idf[term] = round(idf_val, 6)

    frozen_facets = {
        facet_name: dict(sorted(counter.items()))
        for facet_name, counter in facets.items()
    }
    return inverted_index, term_idf, frozen_facets


def assemble_shard_manifest(
    shard_key: str,
    generation_id: str,
    batch_seq: int,
    region_bucket: str,
    price_band: str,
    documents: dict[str, ShardDocument],
    tombstoned_vins: Iterable[str] = (),
) -> ShardGenerationManifest:
    """Build a checksummed immutable ShardGenerationManifest from snapshot documents."""
    tomb_set = sorted({v.upper() for v in tombstoned_vins})
    # Strict batch_seq guard: never let higher-batch docs enter a lower-batch manifest
    eligible_docs = {
        vin: doc
        for vin, doc in sorted(documents.items())
        if doc.batch_seq <= batch_seq
    }
    inverted_index, term_idf, facet_counts = compute_inverted_index_and_idf(eligible_docs)
    numeric_profile = compute_shard_numeric_profile(eligible_docs)

    checksum_body = {
        "shard_key": shard_key,
        "generation_id": generation_id,
        "batch_seq": batch_seq,
        "documents": {vin: doc.to_dict() for vin, doc in sorted(eligible_docs.items())},
        "term_idf": term_idf,
        "tombstoned_vins": tomb_set,
    }
    checksum = canonical_digest(checksum_body)

    return ShardGenerationManifest(
        shard_key=shard_key,
        generation_id=generation_id,
        batch_seq=batch_seq,
        region_bucket=region_bucket,
        price_band=price_band,
        documents=eligible_docs,
        inverted_index=inverted_index,
        term_idf=term_idf,
        facet_counts=facet_counts,
        numeric_profile=numeric_profile,
        tombstoned_vins=tuple(tomb_set),
        manifest_checksum=checksum,
    )
