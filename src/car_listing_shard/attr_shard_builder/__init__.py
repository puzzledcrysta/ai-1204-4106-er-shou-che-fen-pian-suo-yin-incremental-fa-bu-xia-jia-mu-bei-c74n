"""M2: Regional and price-band attribute shard builder with leak-free IDF indexing."""

from car_listing_shard.attr_shard_builder.contracts import (
    ShardBuildResult,
    ShardDocument,
    ShardGenerationManifest,
    ShardNumericProfile,
)
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.attr_shard_builder.shard_idf_indexer import (
    assemble_shard_manifest,
    make_shard_key,
    record_to_shard_doc,
)

__all__ = [
    "AttrShardBuilderService",
    "ShardBuildResult",
    "ShardDocument",
    "ShardGenerationManifest",
    "ShardNumericProfile",
    "assemble_shard_manifest",
    "make_shard_key",
    "record_to_shard_doc",
]
