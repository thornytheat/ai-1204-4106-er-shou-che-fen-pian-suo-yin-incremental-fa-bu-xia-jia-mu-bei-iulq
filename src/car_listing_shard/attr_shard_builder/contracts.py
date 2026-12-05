"""Data contracts for attribute shard manifests, indexed documents, and IDF tables."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class ShardDocument:
    """Indexed used-car document stored inside a regional price-band shard."""

    vin: str
    dealer_id: str
    source_channel: str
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
    tokens: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["highlights"] = list(self.highlights)
        payload["tokens"] = list(self.tokens)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "ShardDocument":
        return cls(
            vin=str(payload["vin"]),
            dealer_id=str(payload["dealer_id"]),
            source_channel=str(payload["source_channel"]),
            city=str(payload["city"]),
            region_bucket=str(payload["region_bucket"]),
            price_band=str(payload["price_band"]),
            mileage_tier=str(payload["mileage_tier"]),
            brand=str(payload["brand"]),
            series=str(payload["series"]),
            trim=str(payload["trim"]),
            model_year=int(payload["model_year"]),
            mileage_km=int(payload["mileage_km"]),
            price_wan=float(payload["price_wan"]),
            gearbox=str(payload["gearbox"]),
            fuel_type=str(payload["fuel_type"]),
            highlights=tuple(payload.get("highlights", ())),
            batch_seq=int(payload["batch_seq"]),
            revision_seq=int(payload["revision_seq"]),
            event_ts_ms=int(payload["event_ts_ms"]),
            tokens=tuple(payload.get("tokens", ())),
        )


@dataclass(frozen=True)
class ShardNumericProfile:
    """Point-in-time numeric distribution statistics computed strictly on <= batch_seq."""

    doc_count: int
    price_mean_wan: float
    price_std_wan: float
    mileage_mean_km: float
    mileage_std_km: float
    avg_doc_token_len: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShardGenerationManifest:
    """Immutable on-disk representation of one shard generation."""

    shard_key: str
    generation_id: str
    batch_seq: int
    region_bucket: str
    price_band: str
    documents: dict[str, ShardDocument]
    inverted_index: dict[str, list[str]]
    term_idf: dict[str, float]
    facet_counts: dict[str, dict[str, int]]
    numeric_profile: ShardNumericProfile
    tombstoned_vins: tuple[str, ...]
    manifest_checksum: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_key": self.shard_key,
            "generation_id": self.generation_id,
            "batch_seq": self.batch_seq,
            "region_bucket": self.region_bucket,
            "price_band": self.price_band,
            "documents": {vin: doc.to_dict() for vin, doc in sorted(self.documents.items())},
            "inverted_index": {term: list(vins) for term, vins in sorted(self.inverted_index.items())},
            "term_idf": dict(sorted(self.term_idf.items())),
            "facet_counts": self.facet_counts,
            "numeric_profile": self.numeric_profile.to_dict(),
            "tombstoned_vins": list(self.tombstoned_vins),
            "manifest_checksum": self.manifest_checksum,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "ShardGenerationManifest":
        docs = {
            vin: ShardDocument.from_dict(doc_data)
            for vin, doc_data in payload.get("documents", {}).items()
        }
        profile_raw = payload["numeric_profile"]
        profile = ShardNumericProfile(
            doc_count=int(profile_raw["doc_count"]),
            price_mean_wan=float(profile_raw["price_mean_wan"]),
            price_std_wan=float(profile_raw["price_std_wan"]),
            mileage_mean_km=float(profile_raw["mileage_mean_km"]),
            mileage_std_km=float(profile_raw["mileage_std_km"]),
            avg_doc_token_len=float(profile_raw["avg_doc_token_len"]),
        )
        return cls(
            shard_key=str(payload["shard_key"]),
            generation_id=str(payload["generation_id"]),
            batch_seq=int(payload["batch_seq"]),
            region_bucket=str(payload["region_bucket"]),
            price_band=str(payload["price_band"]),
            documents=docs,
            inverted_index={k: list(v) for k, v in payload.get("inverted_index", {}).items()},
            term_idf={k: float(v) for k, v in payload.get("term_idf", {}).items()},
            facet_counts=payload.get("facet_counts", {}),
            numeric_profile=profile,
            tombstoned_vins=tuple(payload.get("tombstoned_vins", ())),
            manifest_checksum=str(payload["manifest_checksum"]),
        )


@dataclass
class ShardBuildResult:
    """Summary of an incremental attribute shard generation build."""

    generation_id: str
    target_batch_seq: int
    built_shards: dict[str, ShardGenerationManifest] = field(default_factory=dict)
    manifest_paths: dict[str, str] = field(default_factory=dict)
    future_batch_skipped_vins: list[str] = field(default_factory=list)
    total_indexed_docs: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "target_batch_seq": self.target_batch_seq,
            "shard_count": len(self.built_shards),
            "total_indexed_docs": self.total_indexed_docs,
            "future_batch_skipped_vins": list(self.future_batch_skipped_vins),
            "shards": {
                shard_key: {
                    "generation_id": manifest.generation_id,
                    "doc_count": len(manifest.documents),
                    "term_count": len(manifest.term_idf),
                    "manifest_checksum": manifest.manifest_checksum,
                    "manifest_path": self.manifest_paths.get(shard_key, ""),
                }
                for shard_key, manifest in sorted(self.built_shards.items())
            },
        }
