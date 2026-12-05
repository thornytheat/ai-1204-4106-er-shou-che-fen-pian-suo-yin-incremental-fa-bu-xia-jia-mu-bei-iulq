"""Service facade for cache-epoch-aware faceted retrieval over live shards."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Any

from car_listing_shard.attr_shard_builder.contracts import ShardDocument, ShardGenerationManifest
from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    canonical_digest,
    load_topology_config,
    read_json_file,
)
from car_listing_shard.facet_retriever.contracts import (
    FacetSearchQuery,
    SearchResponse,
)
from car_listing_shard.facet_retriever.hybrid_ranker import (
    evaluate_retrieval_safely,
    matches_hard_facets,
    rank_fuse_candidates,
)
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService


class FacetRetrieverService:
    """Executes faceted hybrid search over active shard pointers with live cache invalidation."""

    def __init__(
        self,
        ledger_db: ShardLedgerDB,
        topology: dict[str, Any] | None = None,
    ) -> None:
        self.ledger_db = ledger_db
        self.topology = topology if topology is not None else load_topology_config()
        self.pointer_service = GenerationPointerService(ledger_db)
        self.tombstone_service = TombstoneSweeperService(ledger_db)
        self.rollback_service = RollbackCoordinatorService(ledger_db)
        self._cached_epoch: int = -1
        self._cached_policy_digest: str = ""
        self._response_cache: dict[str, SearchResponse] = {}
        self._cache_evictions: int = 0

    def _sync_cache_epoch(self) -> tuple[int, str]:
        """Invalidate local query/facet cache whenever SQLite cache_epoch or policy_digest changes."""
        state = self.rollback_service.current_cache_state()
        if state.cache_epoch != self._cached_epoch or state.policy_digest != self._cached_policy_digest:
            if self._response_cache:
                self._cache_evictions += len(self._response_cache)
                self._response_cache.clear()
            self._cached_epoch = state.cache_epoch
            self._cached_policy_digest = state.policy_digest
        return state.cache_epoch, state.policy_digest

    def cache_stats(self) -> dict[str, Any]:
        """Inspect live cache epoch and eviction count for diagnostics."""
        return {
            "cached_epoch": self._cached_epoch,
            "cached_policy_digest": self._cached_policy_digest,
            "cached_entries": len(self._response_cache),
            "total_evictions": self._cache_evictions,
        }

    def search(self, query: FacetSearchQuery, use_cache: bool = True) -> SearchResponse:
        """Search live shards, exclude tombstoned VINs, fuse signals, and compute safe metrics."""
        epoch, policy_digest = self._sync_cache_epoch()
        cache_key = canonical_digest({"epoch": epoch, "policy": policy_digest, "query": query.to_dict()})

        if use_cache and cache_key in self._response_cache:
            cached = self._response_cache[cache_key]
            return SearchResponse(
                cache_epoch=cached.cache_epoch,
                policy_digest=cached.policy_digest,
                cache_hit=True,
                queried_shards=list(cached.queried_shards),
                hits=list(cached.hits),
                facets=cached.facets,
                eval_summary=cached.eval_summary,
            )

        active_pointers = self.pointer_service.list_active_pointers()
        tombstone_vins = self.tombstone_service.get_active_tombstone_vins()

        selected_pointers = []
        for ptr in active_pointers:
            region_part, band_part = ptr.shard_key.split("__", 1)
            if query.region_bucket and region_part != query.region_bucket.strip().lower():
                continue
            if query.price_band and band_part != query.price_band.strip().lower():
                continue
            selected_pointers.append(ptr)

        candidates: list[tuple[str, str, ShardDocument, ShardGenerationManifest]] = []
        total_scanned = 0
        tombstone_filtered = 0
        queried_shards: list[str] = []

        for ptr in selected_pointers:
            queried_shards.append(f"{ptr.shard_key}@{ptr.generation_id}")
            manifest = ShardGenerationManifest.from_dict(read_json_file(Path(ptr.manifest_path)))
            for vin, doc in manifest.documents.items():
                total_scanned += 1
                if vin in tombstone_vins:
                    tombstone_filtered += 1
                    continue
                if matches_hard_facets(doc, query):
                    candidates.append((ptr.shard_key, ptr.generation_id, doc, manifest))

        weights = self.topology.get("ranking_weights", {})
        rrf_k = int(self.topology.get("rrf_k", 24))
        ranked_all = rank_fuse_candidates(candidates, query, weights=weights, rrf_k=rrf_k)
        top_k = max(1, int(query.top_k))
        returned = ranked_all[:top_k]

        facets: dict[str, dict[str, int]] = {
            "brand": defaultdict(int),
            "city": defaultdict(int),
            "price_band": defaultdict(int),
            "fuel_type": defaultdict(int),
        }
        for hit in ranked_all:
            facets["brand"][hit.brand] += 1
            facets["city"][hit.city] += 1
            facets["price_band"][hit.price_band] += 1
            facets["fuel_type"][hit.fuel_type] += 1

        frozen_facets = {k: dict(sorted(v.items())) for k, v in facets.items()}
        summary = evaluate_retrieval_safely(
            all_hits=ranked_all,
            returned_hits=returned,
            total_scanned_docs=total_scanned,
            tombstone_filtered_count=tombstone_filtered,
        )

        response = SearchResponse(
            cache_epoch=epoch,
            policy_digest=policy_digest,
            cache_hit=False,
            queried_shards=queried_shards,
            hits=returned,
            facets=frozen_facets,
            eval_summary=summary,
        )
        if use_cache:
            self._response_cache[cache_key] = response
        return response
