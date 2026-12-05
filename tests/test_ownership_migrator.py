"""Dedicated unit tests for M8 ownership_migrator (includes TRAP-61/67/71)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.core.shard_ledger_db import ShardLedgerDB, load_topology_config
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.ownership_migrator.contracts import MigrationRequest
from car_listing_shard.ownership_migrator.service import OwnershipMigratorService
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
EVAL_TS = 1765000000000

MAGOTAN = "LSVAM4187N2100001"   # beijing / north__midrange / 15.8 万
BYD_HAN = "LGXCE6CB6N0100007"   # hangzhou / east__midrange / 14.2 万
BMW_325 = "LBV5S3108M5100002"   # beijing / north__premium / 26.9 万


class TestOwnershipMigrator(unittest.TestCase):
    """Tests for reprice/relocation ownership migration across attribute shards."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.ledger = ShardLedgerDB(Path(self.tmp.name))
        self.topology = load_topology_config()
        self.parser = VehicleFeedParserService(self.topology)
        self.builder = AttrShardBuilderService(self.ledger)
        self.pointers = GenerationPointerService(self.ledger)
        self.sweeper = TombstoneSweeperService(self.ledger)
        self.migrator = OwnershipMigratorService(self.ledger, self.topology)
        self.retriever = FacetRetrieverService(self.ledger, self.topology)
        self.auditor = ShardAuditTrailService(self.ledger)

        gen1_records = self.parser.parse_feed_file(
            SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=EVAL_TS
        ).accepted_records
        built = self.builder.build_generation("gen_1", 1, gen1_records, carry_forward_active=False)
        self.pointers.commit_build_result(built, actor="test_setup", reason="gen1_baseline")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _search_vins(self, **kwargs) -> list[str]:
        resp = self.retriever.search(FacetSearchQuery(top_k=50, **kwargs), use_cache=False)
        return [h.vin for h in resp.hits]

    def _manifest_doc_vins(self, shard_key: str) -> set[str]:
        ptr = self.pointers.get_pointer(shard_key)
        assert ptr is not None
        import json

        with Path(ptr.manifest_path).open("r", encoding="utf-8") as handle:
            return set(json.load(handle).get("documents", {}).keys())

    def _concurrent_publish_hook(self, shard_key: str, only_attempt: int | None = None):
        """Build a hook that advances one shard pointer like a concurrent publisher."""

        def hook(attempt: int) -> None:
            if only_attempt is not None and attempt != only_attempt:
                return
            ptr = self.pointers.get_pointer(shard_key)
            assert ptr is not None
            self.pointers.commit_pointers(
                [
                    PointerCommitRequest(
                        shard_key=shard_key,
                        generation_id=ptr.generation_id,
                        expected_version=ptr.pointer_version,
                        manifest_checksum="",
                        actor="concurrent_publisher",
                        reason="simulated_concurrent_publish",
                    )
                ]
            )

        return hook

    # ------------------------------------------------------------------ TRAP-61
    def test_reprice_cross_band_migration_leaves_single_copy_and_old_shard_loses_old_price(self) -> None:
        """TRAP-61: after a cross-band reprice, national search shows one copy at the new price."""
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=9.6,
                migration_id="mig-test-reprice-1",
            )
        )
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.migration_scope, "cross_shard")
        self.assertEqual(result.from_shard_key, "north__midrange")
        self.assertEqual(result.to_shard_key, "north__economy")
        self.assertEqual(result.concurrency.policy, "no_conflict")

        # Physical move: old shard no longer holds the VIN, new shard holds exactly one copy.
        self.assertNotIn(MAGOTAN, self._manifest_doc_vins("north__midrange"))
        self.assertIn(MAGOTAN, self._manifest_doc_vins("north__economy"))

        # National search: exactly one copy, at the new price and new shard.
        national = self.retriever.search(
            FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False
        )
        hits = [h for h in national.hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)
        self.assertAlmostEqual(hits[0].price_wan, 9.6)
        self.assertEqual(hits[0].shard_key, "north__economy")
        self.assertEqual(hits[0].price_band, "economy")

        # Old ownership can no longer find the old price.
        old_shard_hits = self._search_vins(region_bucket="north", price_band="midrange")
        self.assertNotIn(MAGOTAN, old_shard_hits)
        old_price_hits = self._search_vins(min_price_wan=15.0, max_price_wan=16.0)
        self.assertNotIn(MAGOTAN, old_price_hits)

        # Ownership ledger points at the new shard; audit stays clean.
        ownership = self.migrator.get_ownership(MAGOTAN)
        assert ownership is not None
        self.assertEqual(ownership["shard_key"], "north__economy")
        self.assertEqual(ownership["revision_seq"], 10)
        audit = self.auditor.run_audit(persist=False)
        self.assertTrue(audit.passed)

    def test_relocation_migration_moves_region_ownership(self) -> None:
        """TRAP-61: a relocation (迁区) moves the listing to the destination region shard."""
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin=BYD_HAN,
                revision_seq=10,
                event_ts_ms=1765001100000,
                new_city="chengdu",
                migration_id="mig-test-relocate-1",
            )
        )
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.from_shard_key, "east__midrange")
        self.assertEqual(result.to_shard_key, "west__midrange")

        self.assertNotIn(BYD_HAN, self._manifest_doc_vins("east__midrange"))
        self.assertIn(BYD_HAN, self._manifest_doc_vins("west__midrange"))
        self.assertIn(BYD_HAN, self._search_vins(region_bucket="west", brand="byd"))
        self.assertNotIn(BYD_HAN, self._search_vins(region_bucket="east", brand="byd"))
        self.assertIn(BYD_HAN, self._search_vins(city="chengdu"))
        self.assertNotIn(BYD_HAN, self._search_vins(city="hangzhou"))

    def test_in_place_reprice_without_band_crossing_keeps_ownership(self) -> None:
        """A reprice that stays inside the same band updates in place, ownership unchanged."""
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=16.4,
                migration_id="mig-test-inplace-1",
            )
        )
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.migration_scope, "in_place")
        self.assertEqual(result.from_shard_key, "north__midrange")
        self.assertEqual(result.to_shard_key, "north__midrange")
        hits = self.retriever.search(
            FacetSearchQuery(brand="volkswagen", price_band="midrange", top_k=50), use_cache=False
        )
        match = [h for h in hits.hits if h.vin == MAGOTAN]
        self.assertEqual(len(match), 1)
        self.assertAlmostEqual(match[0].price_wan, 16.4)

    # ------------------------------------------------------------------ sold carry-forward
    def test_sold_listing_carry_forward_stays_sold_and_out_of_new_shard_stats(self) -> None:
        """Sold VIN migrating along stays sold; new ownership stats/cleanup ignore it."""
        self.sweeper.mark_tombstones(
            [TombstoneMarkRequest(vin=BMW_325, reason="sold_retail_contract", sold_at_ms=1765000500000)]
        )
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin=BMW_325,
                revision_seq=10,
                event_ts_ms=1765001200000,
                new_price_wan=47.5,
                migration_id="mig-test-sold-1",
            )
        )
        self.assertEqual(result.status, "completed")
        self.assertTrue(result.sold_carry_forward)
        self.assertEqual(result.to_shard_key, "north__luxury")

        # Physically excised everywhere: neither old premium nor new luxury holds the doc.
        self.assertNotIn(BMW_325, self._manifest_doc_vins("north__premium"))
        self.assertNotIn(BMW_325, self._manifest_doc_vins("north__luxury"))

        # Still treated as sold: invisible to every search.
        self.assertNotIn(BMW_325, self._search_vins(brand="bmw"))
        self.assertNotIn(BMW_325, self._search_vins(region_bucket="north"))

        # New ownership statistics do not count it as on-sale.
        ptr = self.pointers.get_pointer("north__luxury")
        assert ptr is not None
        self.assertEqual(ptr.doc_count, 0)

        # Tombstone re-homed to the new ownership shard; old row swept by migration.
        tombstones = {t.shard_key: t for t in self.sweeper.list_tombstones() if t.vin == BMW_325}
        self.assertEqual(tombstones["north__luxury"].status, "active_tombstone")
        self.assertEqual(tombstones["north__premium"].status, "swept")

        # New-shard cleanup finds no zombie and no on-sale doc; audit stays green.
        sweep = self.sweeper.sweep_active_shards(shard_keys=["north__luxury"])
        self.assertEqual(sweep.total_zombies_purged, 0)
        audit = self.auditor.run_audit(persist=False)
        self.assertTrue(audit.passed)
        self.assertEqual(audit.total_physical_zombies, 0)

    # ------------------------------------------------------------------ TRAP-67
    def test_late_stale_revision_cannot_pull_back_to_old_shard(self) -> None:
        """TRAP-67: a late old reprice record is rejected and ownership stays put."""
        first = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=9.6,
                migration_id="mig-test-stale-base",
            )
        )
        self.assertEqual(first.status, "completed")
        version_before = self.pointers.get_pointer("north__economy").pointer_version  # type: ignore[union-attr]

        stale = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=5,
                event_ts_ms=1765000500000,
                new_price_wan=15.8,
                migration_id="mig-test-stale-late",
            )
        )
        self.assertEqual(stale.status, "stale_rejected")
        self.assertEqual(stale.to_shard_key, "north__economy")
        self.assertIn("晚到的旧记录", stale.detail)

        ownership = self.migrator.get_ownership(MAGOTAN)
        assert ownership is not None
        self.assertEqual(ownership["shard_key"], "north__economy")
        self.assertEqual(ownership["revision_seq"], 10)
        self.assertEqual(
            self.pointers.get_pointer("north__economy").pointer_version,  # type: ignore[union-attr]
            version_before,
        )
        hits = [h for h in self.retriever.search(FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False).hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)
        self.assertAlmostEqual(hits[0].price_wan, 9.6)

    def test_idempotent_retry_and_resume_never_duplicate_ownership(self) -> None:
        """TRAP-67: same-batch retries and resumed runs replay without duplicating."""
        request = MigrationRequest(
            vin=MAGOTAN,
            revision_seq=10,
            event_ts_ms=1765001000000,
            new_price_wan=9.6,
            migration_id="mig-test-idem-1",
        )
        first = self.migrator.migrate_listing(request)
        self.assertEqual(first.status, "completed")
        self.assertFalse(first.idempotent_replay)
        versions_after_first = {
            sk: self.pointers.get_pointer(sk).pointer_version  # type: ignore[union-attr]
            for sk in ("north__midrange", "north__economy")
        }
        history_len_after_first = len(self.pointers.list_history())

        # Same-batch retry with the identical request.
        retry = self.migrator.migrate_listing(request)
        self.assertEqual(retry.status, "completed")
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.migration_id, first.migration_id)

        # Same logical change arriving under a different client key also replays.
        twin = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=9.6,
                migration_id="mig-test-idem-1-duplicate-key",
            )
        )
        self.assertTrue(twin.idempotent_replay)
        self.assertEqual(twin.migration_id, first.migration_id)

        # No duplicate transitions, versions, or ledger rows; ownership stays single.
        for sk, ver in versions_after_first.items():
            self.assertEqual(self.pointers.get_pointer(sk).pointer_version, ver)  # type: ignore[union-attr]
        self.assertEqual(len(self.pointers.list_history()), history_len_after_first)
        completed = [
            m for m in self.migrator.list_migrations()
            if m["vin"] == MAGOTAN and m["status"] == "completed"
        ]
        self.assertEqual(len(completed), 1)
        hits = [h for h in self.retriever.search(FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False).hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)

    # ------------------------------------------------------------------ TRAP-71
    def test_concurrent_publish_adjudicated_proceed_with_fresh_versions(self) -> None:
        """TRAP-71: contention is adjudicated by proceeding with fresh versions, explained."""
        hook = self._concurrent_publish_hook("north__midrange", only_attempt=1)
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=9.6,
                migration_id="mig-test-contention-1",
            ),
            contention_hook=hook,
        )
        self.assertEqual(result.status, "completed")
        self.assertEqual(result.concurrency.policy, "proceed_with_fresh_versions")
        self.assertEqual(result.concurrency.attempts, 2)
        self.assertIn("north__midrange", result.concurrency.conflicted_shards)
        self.assertIn("裁定", result.concurrency.rationale)
        self.assertIn("暂缓", result.concurrency.rationale)

        # Despite the concurrent publish, the migration converges to a single ownership.
        ownership = self.migrator.get_ownership(MAGOTAN)
        assert ownership is not None
        self.assertEqual(ownership["shard_key"], "north__economy")
        self.assertNotIn(MAGOTAN, self._manifest_doc_vins("north__midrange"))
        hits = [h for h in self.retriever.search(FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False).hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)
        self.assertAlmostEqual(hits[0].price_wan, 9.6)
        audit = self.auditor.run_audit(persist=False)
        self.assertTrue(audit.passed)

    def test_sustained_contention_defers_then_resume_completes_idempotently(self) -> None:
        """TRAP-71: sustained contention defers as a whole; resume finishes without duplicates."""
        hook = self._concurrent_publish_hook("north__midrange", only_attempt=None)
        request = MigrationRequest(
            vin=MAGOTAN,
            revision_seq=10,
            event_ts_ms=1765001000000,
            new_price_wan=9.6,
            migration_id="mig-test-defer-1",
        )
        deferred = self.migrator.migrate_listing(request, max_attempts=2, contention_hook=hook)
        self.assertEqual(deferred.status, "deferred")
        self.assertEqual(deferred.concurrency.policy, "defer_to_next_round")
        self.assertEqual(deferred.concurrency.attempts, 2)
        self.assertIn("整台暂缓", deferred.detail)

        # Deferral left ownership untouched: the old copy still serves (old price hangs one round).
        self.assertIsNone(self.migrator.get_ownership(MAGOTAN))
        self.assertIn(MAGOTAN, self._manifest_doc_vins("north__midrange"))

        # Resume with the same migration_id once contention clears.
        resumed = self.migrator.migrate_listing(request, max_attempts=2)
        self.assertEqual(resumed.status, "completed")
        self.assertEqual(resumed.migration_id, deferred.migration_id)
        self.assertFalse(resumed.idempotent_replay)

        # A further retry replays; exactly one completed ledger row and one searchable copy.
        again = self.migrator.migrate_listing(request, max_attempts=2)
        self.assertTrue(again.idempotent_replay)
        completed = [
            m for m in self.migrator.list_migrations()
            if m["vin"] == MAGOTAN and m["status"] == "completed"
        ]
        self.assertEqual(len(completed), 1)
        hits = [h for h in self.retriever.search(FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False).hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)

    # ------------------------------------------------------------------ misc guards
    def test_unknown_vin_returns_not_found(self) -> None:
        result = self.migrator.migrate_listing(
            MigrationRequest(
                vin="LZZ9Z99Z9Z9999999",
                revision_seq=3,
                event_ts_ms=1765001000000,
                new_price_wan=9.9,
            )
        )
        self.assertEqual(result.status, "not_found")
        self.assertEqual(result.migration_scope, "none")

    def test_retrieval_dedup_filters_stray_copy_resurrected_by_rollback(self) -> None:
        """TRAP-61: a rollback-resurrected stray copy is filtered by the ownership ledger."""
        self.migrator.migrate_listing(
            MigrationRequest(
                vin=MAGOTAN,
                revision_seq=10,
                event_ts_ms=1765001000000,
                new_price_wan=9.6,
                migration_id="mig-test-rollback-guard",
            )
        )
        # Rolling the source shard back to gen_1 physically resurrects the old-price copy.
        from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService

        rollback = RollbackCoordinatorService(self.ledger)
        rollback.rollback(
            target_generation_id="gen_1",
            shard_keys=["north__midrange"],
            actor="test",
            reason="resurrect_stray_copy",
        )
        self.assertIn(MAGOTAN, self._manifest_doc_vins("north__midrange"))

        # National view still shows exactly one copy — the owned one at the new price.
        national = self.retriever.search(FacetSearchQuery(brand="volkswagen", top_k=50), use_cache=False)
        hits = [h for h in national.hits if h.vin == MAGOTAN]
        self.assertEqual(len(hits), 1)
        self.assertAlmostEqual(hits[0].price_wan, 9.6)
        self.assertEqual(hits[0].shard_key, "north__economy")
        self.assertGreater(national.eval_summary.ownership_dedup_filtered_count, 0)  # type: ignore[union-attr]


if __name__ == "__main__":
    unittest.main()
