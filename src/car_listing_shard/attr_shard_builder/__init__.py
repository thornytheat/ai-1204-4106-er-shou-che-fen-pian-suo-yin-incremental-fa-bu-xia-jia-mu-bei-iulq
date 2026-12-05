"""M2: Regional and price-band attribute shard builder with leak-free IDF indexing."""

from car_listing_shard.attr_shard_builder.contracts import (
    ShardBuildResult,
    ShardDocument,
    ShardGenerationManifest,
    ShardNumericProfile,
)
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService

__all__ = [
    "AttrShardBuilderService",
    "ShardBuildResult",
    "ShardDocument",
    "ShardGenerationManifest",
    "ShardNumericProfile",
]
