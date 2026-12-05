"""Core algorithms for reprice/relocation ownership migration across attribute shards."""

from __future__ import annotations

from typing import Any

from car_listing_shard.attr_shard_builder import (
    ShardDocument,
    make_shard_key,
    record_to_shard_doc,
)
from car_listing_shard.core.shard_ledger_db import FeedValidationError, canonical_digest
from car_listing_shard.vehicle_feed_parser import (
    ListingRecord,
    classify_mileage_tier,
    classify_price_band,
)
from car_listing_shard.ownership_migrator.contracts import MigrationRequest


def derive_migration_id(request: MigrationRequest, vin: str) -> str:
    """Derive a deterministic idempotency key when the caller does not supply one.

    Identical retries of the same logical reprice/relocation event collapse onto the
    same migration_id, so same-batch retries and resumed runs never duplicate a move.
    """
    if request.migration_id and request.migration_id.strip():
        return request.migration_id.strip()
    seed = {
        "vin": vin,
        "revision_seq": int(request.revision_seq),
        "event_ts_ms": int(request.event_ts_ms),
        "new_price_wan": request.new_price_wan,
        "new_city": (request.new_city or "").strip().lower() or None,
    }
    return f"mig-{canonical_digest(seed)[:12]}"


def resolve_migration_target(
    old_doc: ShardDocument,
    request: MigrationRequest,
    topology: dict[str, Any],
    city_region_map: dict[str, str],
) -> tuple[str, str, str, float, str]:
    """Resolve the destination shard key for a migrated listing.

    Returns (target_shard_key, region_bucket, price_band, price_wan, city). Attributes
    not overridden by the request are inherited from the current document.
    """
    new_city = (request.new_city or "").strip().lower() or old_doc.city
    if new_city not in city_region_map:
        raise FeedValidationError(
            f"Migration target city '{new_city}' does not map to any configured national region shard"
        )
    new_price = round(float(request.new_price_wan), 2) if request.new_price_wan is not None else old_doc.price_wan
    if new_price <= 0.2 or new_price > 500.0:
        raise FeedValidationError(
            f"Migration target price_wan={new_price} outside (0.2, 500.0]"
        )
    region_bucket = city_region_map[new_city]
    price_band = classify_price_band(new_price, topology)
    return make_shard_key(region_bucket, price_band), region_bucket, price_band, new_price, new_city


def build_migrated_document(
    old_doc: ShardDocument,
    request: MigrationRequest,
    topology: dict[str, Any],
    city_region_map: dict[str, str],
) -> ShardDocument:
    """Rebuild the listing document with new price/city, recomputed band/region and tokens.

    The document keeps its original batch_seq so point-in-time IDF ceilings of both the
    source and target shards stay free of future-batch leakage (TRAP-42 preserved).
    """
    _, region_bucket, price_band, new_price, new_city = resolve_migration_target(
        old_doc, request, topology, city_region_map
    )
    record = ListingRecord(
        vin=old_doc.vin,
        dealer_id=old_doc.dealer_id,
        source_channel=old_doc.source_channel,
        source_priority=0,
        city=new_city,
        region_bucket=region_bucket,
        price_band=price_band,
        mileage_tier=classify_mileage_tier(old_doc.mileage_km, topology),
        brand=old_doc.brand,
        series=old_doc.series,
        trim=old_doc.trim,
        model_year=old_doc.model_year,
        mileage_km=old_doc.mileage_km,
        price_wan=new_price,
        gearbox=old_doc.gearbox,
        fuel_type=old_doc.fuel_type,
        highlights=old_doc.highlights,
        batch_seq=old_doc.batch_seq,
        revision_seq=int(request.revision_seq),
        event_ts_ms=int(request.event_ts_ms),
        effective_from_ms=0,
        effective_until_ms=0,
    )
    return record_to_shard_doc(record)


def build_concurrency_rationale(
    policy: str,
    vin: str,
    conflicted_shards: tuple[str, ...],
    attempts: int,
) -> str:
    """Render the human-auditable basis for the system's concurrency adjudication."""
    shards = ", ".join(conflicted_shards) if conflicted_shards else "-"
    if policy == "no_conflict":
        return (
            f"车源 {vin} 的归属迁移在首次尝试即以单事务完成双分片指针切换，"
            "未检测到并发发布竞争；源片迁出与目标片迁入同生同灭，检索侧始终只能看到一份。"
        )
    if policy == "proceed_with_fresh_versions":
        return (
            f"迁移提交期间检测到分片（{shards}）被其他发布并发推进（第 {attempts} 次尝试成功）。"
            "系统裁定照常迁出而非整台暂缓：暂缓会让旧价在旧归属继续挂载至少一个发布轮次，"
            "属于确定性的陈旧数据外溢；照常迁出的代价仅是并发进位间隙内旧片可能短暂残留一份旧副本，"
            "该风险由两道防线封顶——(1) 源片与目标片指针在同一 SQLite 事务内原子切换，"
            "(2) 检索层按 vin_ownership 归属台账对跨片重复 VIN 去重，归属副本立即失效。"
            "因此选择基于最新活跃清单重建并以新鲜版本号重试，最终仍收敛为同一份归属。"
        )
    return (
        f"迁移在连续 {attempts} 次尝试内持续遭遇分片（{shards}）并发发布推进，乐观锁版本无法收敛。"
        "系统裁定整台暂缓至下一轮：继续重试的边际收益递减，且旧价多挂一轮的影响有界"
        "（检索层归属去重仍保证全国视图不放大为长期双份）。"
        "同一 migration_id 可幂等续跑，不会重复迁出。"
    )
