"""Service facade for atomic reprice/relocation ownership migration between shards."""

from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable

from car_listing_shard.attr_shard_builder import (
    ShardGenerationManifest,
    assemble_shard_manifest,
)
from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    StalePointerVersionError,
    canonical_digest,
    load_topology_config,
    read_json_file,
    write_json_atomic,
)
from car_listing_shard.generation_pointer import (
    GenerationPointerService,
    PointerCommitRequest,
)
from car_listing_shard.ownership_migrator.contracts import (
    POLICY_DEFER_TO_NEXT_ROUND,
    POLICY_NO_CONFLICT,
    POLICY_PROCEED_WITH_FRESH_VERSIONS,
    STATUS_COMPLETED,
    STATUS_DEFERRED,
    STATUS_NOT_FOUND,
    STATUS_STALE_REJECTED,
    ConcurrencyDecision,
    MigrationRequest,
    MigrationResult,
)
from car_listing_shard.ownership_migrator.migration_engine import (
    build_concurrency_rationale,
    build_migrated_document,
    derive_migration_id,
    resolve_migration_target,
)
from car_listing_shard.vehicle_feed_parser import build_city_region_map

# Hook signature used to inject deterministic publish contention in tests/chaos drills.
ContentionHook = Callable[[int], None]


class OwnershipMigratorService:
    """Moves a listing's ownership across region/price-band shards atomically and idempotently."""

    def __init__(self, ledger_db: ShardLedgerDB, topology: dict[str, Any] | None = None) -> None:
        self.ledger_db = ledger_db
        self.topology = topology if topology is not None else load_topology_config()
        self.city_region_map = build_city_region_map(self.topology)
        self.pointer_service = GenerationPointerService(ledger_db)
        migration_cfg = self.topology.get("migration", {})
        self.max_commit_attempts = int(migration_cfg.get("max_commit_attempts", 3))

    # ------------------------------------------------------------------ queries
    def get_ownership(self, vin: str) -> dict[str, Any] | None:
        """Return the authoritative ownership row for one VIN, if it ever migrated."""
        return self.ledger_db.read_vin_ownership_map().get(vin.strip().upper())

    def list_migrations(self, limit: int = 50) -> list[dict[str, Any]]:
        """List persisted migration ledger entries (completed and deferred)."""
        conn = self.ledger_db.connect()
        try:
            rows = conn.execute(
                """
                SELECT migration_id, vin, from_shard_key, to_shard_key, revision_seq,
                       event_ts_ms, sold_carry_forward, status, decision_json, created_at_ms
                FROM migration_ledger
                ORDER BY created_at_ms DESC, migration_id ASC
                LIMIT ?
                """,
                (int(limit),),
            ).fetchall()
            return [
                {
                    "migration_id": str(r["migration_id"]),
                    "vin": str(r["vin"]),
                    "from_shard_key": r["from_shard_key"],
                    "to_shard_key": r["to_shard_key"],
                    "revision_seq": int(r["revision_seq"]),
                    "event_ts_ms": int(r["event_ts_ms"]),
                    "sold_carry_forward": bool(r["sold_carry_forward"]),
                    "status": str(r["status"]),
                    "result": json.loads(str(r["decision_json"])),
                    "created_at_ms": int(r["created_at_ms"]),
                }
                for r in rows
            ]
        finally:
            conn.close()

    def _find_completed_migration(
        self,
        migration_id: str,
        vin: str,
        revision_seq: int,
    ) -> MigrationResult | None:
        """Look up an already-completed migration for idempotent replay."""
        conn = self.ledger_db.connect()
        try:
            row = conn.execute(
                "SELECT decision_json FROM migration_ledger WHERE migration_id = ? AND status = 'completed'",
                (migration_id,),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    """
                    SELECT decision_json FROM migration_ledger
                    WHERE vin = ? AND revision_seq = ? AND status = 'completed'
                    """,
                    (vin, int(revision_seq)),
                ).fetchone()
            if row is None:
                return None
            recorded = MigrationResult.from_dict(json.loads(str(row["decision_json"])))
            return replace(recorded, idempotent_replay=True)
        finally:
            conn.close()

    # ------------------------------------------------------------------ helpers
    def _load_active_manifests(self) -> dict[str, ShardGenerationManifest]:
        manifests: dict[str, ShardGenerationManifest] = {}
        for ptr in self.pointer_service.list_active_pointers():
            manifests[ptr.shard_key] = ShardGenerationManifest.from_dict(
                read_json_file(Path(ptr.manifest_path))
            )
        return manifests

    @staticmethod
    def _pick_primary_source(
        holders: list[str],
        manifests: dict[str, ShardGenerationManifest],
        vin: str,
        ownership: dict[str, Any] | None,
    ) -> str:
        """Deterministically choose the authoritative current shard for the VIN."""
        if ownership and ownership["shard_key"] in holders:
            return str(ownership["shard_key"])
        for shard_key in sorted(holders):
            doc = manifests[shard_key].documents[vin]
            if f"{doc.region_bucket}__{doc.price_band}" == shard_key:
                return shard_key
        return sorted(holders)[0]

    @staticmethod
    def _rehome_tombstones(
        conn: sqlite3.Connection,
        vin: str,
        target_shard_key: str,
        migration_generation_id: str,
        now_ms: int,
    ) -> bool:
        """Move active sold/delisted tombstones to the new ownership shard.

        The vehicle stays logically sold: prior rows are marked swept by the migration
        generation and a fresh active tombstone is anchored at the target shard so the
        new ownership's sweeper and statistics never count it as on-sale.
        """
        rows = conn.execute(
            """
            SELECT shard_key, reason, sold_at_ms FROM tombstone_ledger
            WHERE vin = ? AND status = 'active_tombstone'
            """,
            (vin,),
        ).fetchall()
        if not rows:
            return False
        latest = max(rows, key=lambda r: (int(r["sold_at_ms"]), str(r["shard_key"])))
        for row in rows:
            conn.execute(
                """
                UPDATE tombstone_ledger
                SET status = 'swept', swept_generation_id = ?
                WHERE vin = ? AND shard_key = ?
                """,
                (migration_generation_id, vin, str(row["shard_key"])),
            )
        conn.execute(
            """
            INSERT INTO tombstone_ledger (
                vin, shard_key, reason, sold_at_ms, marked_at_ms, swept_generation_id, status
            ) VALUES (?, ?, ?, ?, ?, NULL, 'active_tombstone')
            ON CONFLICT(vin, shard_key) DO UPDATE SET
                reason = excluded.reason,
                sold_at_ms = excluded.sold_at_ms,
                marked_at_ms = excluded.marked_at_ms,
                swept_generation_id = NULL,
                status = 'active_tombstone'
            """,
            (vin, target_shard_key, str(latest["reason"]), int(latest["sold_at_ms"]), now_ms),
        )
        return True

    # ------------------------------------------------------------------ command
    def migrate_listing(
        self,
        request: MigrationRequest,
        *,
        max_attempts: int | None = None,
        contention_hook: ContentionHook | None = None,
    ) -> MigrationResult:
        """Execute one reprice/relocation ownership migration with adjudicated concurrency.

        Guarantees:
          * atomicity: source excision and target insertion commit in one SQLite transaction;
          * idempotency: same migration_id (or same vin+revision_seq) replays the recorded
            outcome without duplicating pointer transitions;
          * stale guard: a revision_seq not newer than the current ownership/physical
            revision is rejected and can never pull the vehicle back to its old shard;
          * adjudication: publish contention is resolved by proceeding with fresh versions
            (bounded retries), or deferring to the next round with a persisted rationale.
        """
        vin = request.vin.strip().upper()
        if not vin:
            raise ValueError("migration request requires a non-empty vin")
        migration_id = derive_migration_id(request, vin)
        attempts_cap = max(1, int(max_attempts)) if max_attempts is not None else self.max_commit_attempts

        # 1) Idempotent replay: identical retry or same logical change already applied.
        replay = self._find_completed_migration(migration_id, vin, int(request.revision_seq))
        if replay is not None:
            return replay

        # 2) Stale guard: late-arriving older revisions can never reclaim ownership.
        ownership = self.get_ownership(vin)
        ownership_revision = int(ownership["revision_seq"]) if ownership else -1
        if ownership is not None and int(request.revision_seq) <= ownership_revision:
            return MigrationResult(
                migration_id=migration_id,
                vin=vin,
                status=STATUS_STALE_REJECTED,
                migration_scope="none",
                from_shard_key=None,
                to_shard_key=str(ownership["shard_key"]),
                from_price_wan=None,
                to_price_wan=None,
                revision_seq=int(request.revision_seq),
                sold_carry_forward=False,
                idempotent_replay=False,
                excised_shard_keys=(),
                generation_ids={},
                pointer_versions={},
                cache_epoch_after=int(self.ledger_db.read_cache_state()["cache_epoch"]),
                concurrency=ConcurrencyDecision(
                    policy=POLICY_NO_CONFLICT,
                    attempts=0,
                    max_attempts=attempts_cap,
                    conflicted_shards=(),
                    rationale="请求在进入提交流程前即被修订号守卫拦截，未发生任何并发提交。",
                ),
                detail=(
                    f"改价/迁区记录的修订号 {request.revision_seq} 不晚于当前归属已应用的 "
                    f"{ownership_revision}，判定为晚到的旧记录；车源归属保持 "
                    f"{ownership['shard_key']} 不变，不会被拉回旧归属。"
                ),
            )

        # 3) Bounded-attempt commit loop with concurrency adjudication.
        conflicted: list[str] = []
        attempt = 0
        while attempt < attempts_cap:
            attempt += 1
            manifests = self._load_active_manifests()
            pointers = {p.shard_key: p for p in self.pointer_service.list_active_pointers()}
            holders = sorted(sk for sk, m in manifests.items() if vin in m.documents)
            if not holders:
                return MigrationResult(
                    migration_id=migration_id,
                    vin=vin,
                    status=STATUS_NOT_FOUND,
                    migration_scope="none",
                    from_shard_key=None,
                    to_shard_key=None,
                    from_price_wan=None,
                    to_price_wan=None,
                    revision_seq=int(request.revision_seq),
                    sold_carry_forward=False,
                    idempotent_replay=False,
                    excised_shard_keys=(),
                    generation_ids={},
                    pointer_versions={},
                    cache_epoch_after=int(self.ledger_db.read_cache_state()["cache_epoch"]),
                    concurrency=ConcurrencyDecision(
                        policy=POLICY_NO_CONFLICT,
                        attempts=attempt,
                        max_attempts=attempts_cap,
                        conflicted_shards=tuple(conflicted),
                        rationale="未在任何活跃分片定位到该车源，迁移未进入提交流程。",
                    ),
                    detail=(
                        f"车源 {vin} 不在任何活跃分片的物理清单中（可能从未发布或已被彻底清理），"
                        "归属迁移未执行。"
                    ),
                )

            primary_source = self._pick_primary_source(holders, manifests, vin, ownership)
            old_doc = manifests[primary_source].documents[vin]
            if ownership is None and int(request.revision_seq) <= old_doc.revision_seq:
                # Never migrated but the feed already carries a newer/equal revision.
                return MigrationResult(
                    migration_id=migration_id,
                    vin=vin,
                    status=STATUS_STALE_REJECTED,
                    migration_scope="none",
                    from_shard_key=None,
                    to_shard_key=primary_source,
                    from_price_wan=old_doc.price_wan,
                    to_price_wan=None,
                    revision_seq=int(request.revision_seq),
                    sold_carry_forward=False,
                    idempotent_replay=False,
                    excised_shard_keys=(),
                    generation_ids={},
                    pointer_versions={},
                    cache_epoch_after=int(self.ledger_db.read_cache_state()["cache_epoch"]),
                    concurrency=ConcurrencyDecision(
                        policy=POLICY_NO_CONFLICT,
                        attempts=attempt,
                        max_attempts=attempts_cap,
                        conflicted_shards=tuple(conflicted),
                        rationale="请求修订号不晚于物理清单中的现行修订，被修订号守卫拦截。",
                    ),
                    detail=(
                        f"改价/迁区记录的修订号 {request.revision_seq} 不晚于车源现行修订 "
                        f"{old_doc.revision_seq}，判定为晚到的旧记录；归属保持 {primary_source} 不变。"
                    ),
                )

            target_key, _, _, new_price, _ = resolve_migration_target(
                old_doc, request, self.topology, self.city_region_map
            )
            migrated_doc = build_migrated_document(old_doc, request, self.topology, self.city_region_map)
            scope = "in_place" if target_key == primary_source else "cross_shard"
            impacted = sorted(set(holders) | {target_key})
            generation_ids = {
                sk: (f"{migration_id}_in_{sk}" if sk == target_key else f"{migration_id}_out_{sk}")
                for sk in impacted
            }
            expected_versions = {
                sk: (pointers[sk].pointer_version if sk in pointers else 0) for sk in impacted
            }

            # Chaos/testing seam: let a concurrent publisher advance a shard between our
            # snapshot and commit so the optimistic-lock adjudication path is exercised.
            if contention_hook is not None:
                contention_hook(attempt)

            now_ms = int(time.time() * 1000)
            try:
                with self.ledger_db.transaction(immediate=True) as conn:
                    sold_carry = self._vin_has_active_tombstone(conn, vin)
                    built_checksums: dict[str, str] = {}
                    for shard_key in impacted:
                        prior = manifests.get(shard_key)
                        prior_docs = dict(prior.documents) if prior is not None else {}
                        if vin in prior_docs:
                            prior_docs.pop(vin, None)
                        if shard_key == target_key and not sold_carry:
                            prior_docs[vin] = migrated_doc
                        prior_batch = prior.batch_seq if prior is not None else 0
                        batch_seq = (
                            max(prior_batch, migrated_doc.batch_seq)
                            if shard_key == target_key
                            else prior_batch
                        )
                        region_bucket, price_band = shard_key.split("__", 1)
                        manifest = assemble_shard_manifest(
                            shard_key=shard_key,
                            generation_id=generation_ids[shard_key],
                            batch_seq=batch_seq,
                            region_bucket=region_bucket,
                            price_band=price_band,
                            documents=prior_docs,
                            tombstoned_vins=(),
                        )
                        manifest_path = self.ledger_db.manifest_path_for(shard_key, manifest.generation_id)
                        write_json_atomic(manifest_path, manifest.to_dict())
                        conn.execute(
                            """
                            INSERT OR REPLACE INTO shard_generations (
                                shard_key, generation_id, batch_seq, region_bucket, price_band,
                                doc_count, tombstone_count, manifest_path, manifest_checksum, created_at_ms
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                shard_key,
                                manifest.generation_id,
                                manifest.batch_seq,
                                region_bucket,
                                price_band,
                                len(manifest.documents),
                                len(manifest.tombstoned_vins),
                                str(manifest_path),
                                manifest.manifest_checksum,
                                now_ms,
                            ),
                        )
                        built_checksums[shard_key] = manifest.manifest_checksum

                    commit_requests = [
                        PointerCommitRequest(
                            shard_key=shard_key,
                            generation_id=generation_ids[shard_key],
                            expected_version=expected_versions[shard_key],
                            manifest_checksum=built_checksums[shard_key],
                            actor=request.actor,
                            policy_tag="ownership_migration",
                            reason=f"ownership_migration:{vin}:{migration_id}",
                        )
                        for shard_key in impacted
                    ]
                    batch_commit = self.pointer_service.commit_pointers(commit_requests, conn=conn)

                    sold_carry_forward = False
                    if sold_carry:
                        sold_carry_forward = self._rehome_tombstones(
                            conn, vin, target_key, generation_ids[primary_source], now_ms
                        )

                    conn.execute(
                        """
                        INSERT INTO vin_ownership (
                            vin, shard_key, revision_seq, event_ts_ms, migration_id, updated_at_ms
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(vin) DO UPDATE SET
                            shard_key = excluded.shard_key,
                            revision_seq = excluded.revision_seq,
                            event_ts_ms = excluded.event_ts_ms,
                            migration_id = excluded.migration_id,
                            updated_at_ms = excluded.updated_at_ms
                        """,
                        (
                            vin,
                            target_key,
                            int(request.revision_seq),
                            int(request.event_ts_ms),
                            migration_id,
                            now_ms,
                        ),
                    )

                    policy_digest = f"mig-{canonical_digest([vin, migration_id, target_key])[:16]}"
                    cache_epoch = self.ledger_db.bump_cache_epoch(
                        reason=f"ownership_migration:{vin}",
                        policy_digest=policy_digest,
                        conn=conn,
                    )

                    pointer_versions = {
                        state.shard_key: state.pointer_version
                        for state in batch_commit.committed_pointers
                    }
                    policy = (
                        POLICY_NO_CONFLICT if not conflicted else POLICY_PROCEED_WITH_FRESH_VERSIONS
                    )
                    result = MigrationResult(
                        migration_id=migration_id,
                        vin=vin,
                        status=STATUS_COMPLETED,
                        migration_scope=scope,
                        from_shard_key=primary_source,
                        to_shard_key=target_key,
                        from_price_wan=old_doc.price_wan,
                        to_price_wan=new_price,
                        revision_seq=int(request.revision_seq),
                        sold_carry_forward=sold_carry_forward,
                        idempotent_replay=False,
                        excised_shard_keys=tuple(sk for sk in holders if sk != target_key),
                        generation_ids=dict(generation_ids),
                        pointer_versions=pointer_versions,
                        cache_epoch_after=cache_epoch,
                        concurrency=ConcurrencyDecision(
                            policy=policy,
                            attempts=attempt,
                            max_attempts=attempts_cap,
                            conflicted_shards=tuple(conflicted),
                            rationale=build_concurrency_rationale(policy, vin, tuple(conflicted), attempt),
                        ),
                        detail=self._render_completion_detail(
                            vin=vin,
                            scope=scope,
                            primary_source=primary_source,
                            target_key=target_key,
                            old_price=old_doc.price_wan,
                            new_price=new_price,
                            sold_carry_forward=sold_carry_forward,
                        ),
                    )
                    conn.execute(
                        """
                        DELETE FROM migration_ledger WHERE vin = ? AND revision_seq = ?
                        """,
                        (vin, int(request.revision_seq)),
                    )
                    conn.execute(
                        """
                        INSERT INTO migration_ledger (
                            migration_id, vin, from_shard_key, to_shard_key, revision_seq,
                            event_ts_ms, sold_carry_forward, status, decision_json, created_at_ms
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            migration_id,
                            vin,
                            primary_source,
                            target_key,
                            int(request.revision_seq),
                            int(request.event_ts_ms),
                            1 if sold_carry_forward else 0,
                            STATUS_COMPLETED,
                            json.dumps(result.to_dict(), ensure_ascii=False, sort_keys=True),
                            now_ms,
                        ),
                    )
                return result
            except StalePointerVersionError as exc:
                conflicted.append(exc.shard_key)
                continue

        # 4) Retries exhausted: defer as a whole and persist the adjudicated outcome.
        deferred = MigrationResult(
            migration_id=migration_id,
            vin=vin,
            status=STATUS_DEFERRED,
            migration_scope="none",
            from_shard_key=None,
            to_shard_key=None,
            from_price_wan=None,
            to_price_wan=None,
            revision_seq=int(request.revision_seq),
            sold_carry_forward=False,
            idempotent_replay=False,
            excised_shard_keys=(),
            generation_ids={},
            pointer_versions={},
            cache_epoch_after=int(self.ledger_db.read_cache_state()["cache_epoch"]),
            concurrency=ConcurrencyDecision(
                policy=POLICY_DEFER_TO_NEXT_ROUND,
                attempts=attempt,
                max_attempts=attempts_cap,
                conflicted_shards=tuple(conflicted),
                rationale=build_concurrency_rationale(
                    POLICY_DEFER_TO_NEXT_ROUND, vin, tuple(conflicted), attempt
                ),
            ),
            detail=(
                f"迁移在 {attempt} 次尝试内持续与并发发布竞争，系统裁定整台暂缓："
                "旧价在旧归属多挂一轮，但同一 migration_id 可幂等续跑，不会重复迁出。"
            ),
        )
        with self.ledger_db.transaction(immediate=True) as conn:
            conn.execute(
                "DELETE FROM migration_ledger WHERE vin = ? AND revision_seq = ?",
                (vin, int(request.revision_seq)),
            )
            conn.execute(
                """
                INSERT INTO migration_ledger (
                    migration_id, vin, from_shard_key, to_shard_key, revision_seq,
                    event_ts_ms, sold_carry_forward, status, decision_json, created_at_ms
                ) VALUES (?, ?, NULL, NULL, ?, ?, 0, ?, ?, ?)
                """,
                (
                    migration_id,
                    vin,
                    int(request.revision_seq),
                    int(request.event_ts_ms),
                    STATUS_DEFERRED,
                    json.dumps(deferred.to_dict(), ensure_ascii=False, sort_keys=True),
                    int(time.time() * 1000),
                ),
            )
        return deferred

    # ------------------------------------------------------------------ internals
    @staticmethod
    def _vin_has_active_tombstone(conn: sqlite3.Connection, vin: str) -> bool:
        row = conn.execute(
            "SELECT 1 FROM tombstone_ledger WHERE vin = ? AND status = 'active_tombstone' LIMIT 1",
            (vin,),
        ).fetchone()
        return row is not None

    @staticmethod
    def _render_completion_detail(
        vin: str,
        scope: str,
        primary_source: str,
        target_key: str,
        old_price: float,
        new_price: float,
        sold_carry_forward: bool,
    ) -> str:
        if scope == "in_place":
            base = (
                f"车源 {vin} 改价 {old_price}→{new_price} 万未跨越价格带/区域，"
                f"已在原归属 {primary_source} 内原子更新并推进修订号，归属不变。"
            )
        else:
            base = (
                f"车源 {vin} 已从 {primary_source} 迁至 {target_key}"
                f"（价格 {old_price}→{new_price} 万），源片迁出与目标片迁入在同一事务提交，"
                "全国检索结果只保留一份，旧归属即时查不到旧价。"
            )
        if sold_carry_forward:
            base += "该车源已售：墓碑随迁至新归属，新归属的清理与在售统计均不计入它。"
        return base
