"""Data contracts for reprice/relocation ownership migration between shards."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

# Terminal lifecycle states of a migration request.
STATUS_COMPLETED = "completed"
STATUS_DEFERRED = "deferred"
STATUS_STALE_REJECTED = "stale_rejected"
STATUS_NOT_FOUND = "not_found"

# Concurrency adjudication policies chosen by the migration engine.
POLICY_NO_CONFLICT = "no_conflict"
POLICY_PROCEED_WITH_FRESH_VERSIONS = "proceed_with_fresh_versions"
POLICY_DEFER_TO_NEXT_ROUND = "defer_to_next_round"


@dataclass(frozen=True)
class MigrationRequest:
    """One reprice (改价) or relocation (迁区) event that may move a VIN across shards."""

    vin: str
    revision_seq: int
    event_ts_ms: int
    new_price_wan: float | None = None
    new_city: str | None = None
    migration_id: str | None = None
    actor: str = "migration_api"
    reason: str = "reprice_or_relocation"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ConcurrencyDecision:
    """Adjudication record explaining how publish contention was handled, and why."""

    policy: str
    attempts: int
    max_attempts: int
    conflicted_shards: tuple[str, ...]
    rationale: str

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["conflicted_shards"] = list(self.conflicted_shards)
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "ConcurrencyDecision":
        return cls(
            policy=str(payload["policy"]),
            attempts=int(payload["attempts"]),
            max_attempts=int(payload["max_attempts"]),
            conflicted_shards=tuple(payload.get("conflicted_shards", ())),
            rationale=str(payload["rationale"]),
        )


@dataclass(frozen=True)
class MigrationResult:
    """Deterministic, persistable outcome of one ownership migration request."""

    migration_id: str
    vin: str
    status: str
    migration_scope: str
    from_shard_key: str | None
    to_shard_key: str | None
    from_price_wan: float | None
    to_price_wan: float | None
    revision_seq: int
    sold_carry_forward: bool
    idempotent_replay: bool
    excised_shard_keys: tuple[str, ...]
    generation_ids: dict[str, str]
    pointer_versions: dict[str, int]
    cache_epoch_after: int
    concurrency: ConcurrencyDecision
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "migration_id": self.migration_id,
            "vin": self.vin,
            "status": self.status,
            "migration_scope": self.migration_scope,
            "from_shard_key": self.from_shard_key,
            "to_shard_key": self.to_shard_key,
            "from_price_wan": self.from_price_wan,
            "to_price_wan": self.to_price_wan,
            "revision_seq": self.revision_seq,
            "sold_carry_forward": self.sold_carry_forward,
            "idempotent_replay": self.idempotent_replay,
            "excised_shard_keys": list(self.excised_shard_keys),
            "generation_ids": dict(self.generation_ids),
            "pointer_versions": dict(self.pointer_versions),
            "cache_epoch_after": self.cache_epoch_after,
            "concurrency": self.concurrency.to_dict(),
            "detail": self.detail,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "MigrationResult":
        return cls(
            migration_id=str(payload["migration_id"]),
            vin=str(payload["vin"]),
            status=str(payload["status"]),
            migration_scope=str(payload.get("migration_scope", "none")),
            from_shard_key=payload.get("from_shard_key"),
            to_shard_key=payload.get("to_shard_key"),
            from_price_wan=payload.get("from_price_wan"),
            to_price_wan=payload.get("to_price_wan"),
            revision_seq=int(payload["revision_seq"]),
            sold_carry_forward=bool(payload.get("sold_carry_forward", False)),
            idempotent_replay=bool(payload.get("idempotent_replay", False)),
            excised_shard_keys=tuple(payload.get("excised_shard_keys", ())),
            generation_ids={str(k): str(v) for k, v in payload.get("generation_ids", {}).items()},
            pointer_versions={str(k): int(v) for k, v in payload.get("pointer_versions", {}).items()},
            cache_epoch_after=int(payload.get("cache_epoch_after", 0)),
            concurrency=ConcurrencyDecision.from_dict(payload["concurrency"]),
            detail=str(payload.get("detail", "")),
        )


@dataclass
class MigrationAttemptState:
    """Mutable per-request scratch state used by the migration engine retry loop."""

    conflicted_shards: list[str] = field(default_factory=list)
    attempts: int = 0
