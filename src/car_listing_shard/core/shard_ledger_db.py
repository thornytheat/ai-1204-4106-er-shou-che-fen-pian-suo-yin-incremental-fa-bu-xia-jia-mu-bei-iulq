"""SQLite WAL state store, atomic JSON manifest I/O, and domain errors."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "configs" / "shard_topology.json"


class ShardDomainError(Exception):
    """Base exception for car listing shard engine failures."""


class FeedValidationError(ShardDomainError):
    """Raised when an incoming vehicle listing feed cannot be parsed."""


class StalePointerVersionError(ShardDomainError):
    """Raised when optimistic version check rejects a stale generation commit."""

    def __init__(self, shard_key: str, expected_version: int, actual_version: int) -> None:
        self.shard_key = shard_key
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"Stale pointer commit on shard={shard_key}: "
            f"expected_version={expected_version}, actual_version={actual_version}"
        )


class RollbackTargetError(ShardDomainError):
    """Raised when a requested rollback generation does not exist or fails verification."""


class AuditQuiescenceTimeoutError(ShardDomainError):
    """Raised when concurrent delist writes never settle before audit issuance deadline."""

    def __init__(
        self,
        order_key: str,
        watermark: dict[str, Any],
        waited_ms: int,
        settle_window_ms: float,
    ) -> None:
        self.order_key = order_key
        self.watermark = watermark
        self.waited_ms = waited_ms
        self.settle_window_ms = settle_window_ms
        super().__init__(
            f"Rollback audit '{order_key}' deferred: tombstone writes remained active after "
            f"{waited_ms}ms (settle window {settle_window_ms}ms); current watermark={watermark}. "
            "Retry issuance once delist writes quiesce so the certificate can represent the "
            "final effective state without dropping late delisting records."
        )


class ShardIntegrityError(ShardDomainError):
    """Raised when shard manifest checksum or zombie invariants are broken."""


def canonical_digest(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest over canonical JSON."""
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def write_json_atomic(path: Path, payload: Any) -> Path:
    """Write JSON payload to disk atomically via temp file replacement."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return target


def read_json_file(path: Path) -> Any:
    """Read UTF-8 JSON file from disk."""
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def load_topology_config(config_path: Path | str | None = None) -> dict[str, Any]:
    """Load shard topology configuration from disk."""
    env_path = os.environ.get("CAR_SHARD_CONFIG")
    resolved = Path(config_path) if config_path else (Path(env_path) if env_path else DEFAULT_CONFIG_PATH)
    return read_json_file(resolved)


class ShardLedgerDB:
    """SQLite WAL ledger backing generation pointers, tombstones, cache epoch, and audits."""

    SCHEMA_SQL = """
    CREATE TABLE IF NOT EXISTS shard_generations (
        shard_key TEXT NOT NULL,
        generation_id TEXT NOT NULL,
        batch_seq INTEGER NOT NULL,
        region_bucket TEXT NOT NULL,
        price_band TEXT NOT NULL,
        doc_count INTEGER NOT NULL,
        tombstone_count INTEGER NOT NULL DEFAULT 0,
        manifest_path TEXT NOT NULL,
        manifest_checksum TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL,
        PRIMARY KEY (shard_key, generation_id)
    );

    CREATE TABLE IF NOT EXISTS active_pointers (
        shard_key TEXT PRIMARY KEY,
        generation_id TEXT NOT NULL,
        pointer_version INTEGER NOT NULL,
        manifest_checksum TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        actor TEXT NOT NULL,
        policy_tag TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS pointer_transitions (
        transition_id INTEGER PRIMARY KEY AUTOINCREMENT,
        shard_key TEXT NOT NULL,
        from_generation_id TEXT,
        to_generation_id TEXT NOT NULL,
        from_version INTEGER NOT NULL,
        to_version INTEGER NOT NULL,
        action TEXT NOT NULL,
        actor TEXT NOT NULL,
        reason TEXT NOT NULL,
        ticket_id TEXT,
        created_at_ms INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS tombstone_ledger (
        vin TEXT NOT NULL,
        shard_key TEXT NOT NULL,
        reason TEXT NOT NULL,
        sold_at_ms INTEGER NOT NULL,
        marked_at_ms INTEGER NOT NULL,
        swept_generation_id TEXT,
        status TEXT NOT NULL,
        PRIMARY KEY (vin, shard_key)
    );

    CREATE TABLE IF NOT EXISTS cache_control (
        scope_key TEXT PRIMARY KEY,
        cache_epoch INTEGER NOT NULL,
        policy_digest TEXT NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        last_reason TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS audit_records (
        audit_id TEXT PRIMARY KEY,
        created_at_ms INTEGER NOT NULL,
        active_shard_count INTEGER NOT NULL,
        zombie_count INTEGER NOT NULL,
        mismatch_count INTEGER NOT NULL,
        passed INTEGER NOT NULL,
        checksum TEXT NOT NULL,
        report_json TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS tombstone_write_journal (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_key TEXT NOT NULL,
        vin TEXT NOT NULL,
        shard_key TEXT NOT NULL,
        reason TEXT NOT NULL,
        sold_at_ms INTEGER NOT NULL,
        marked_at_ms INTEGER NOT NULL,
        created_at_ms INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS rollback_orders (
        order_id TEXT PRIMARY KEY,
        ticket_id TEXT NOT NULL,
        target_generation_id TEXT,
        shard_keys_json TEXT NOT NULL,
        actor TEXT NOT NULL,
        reason TEXT NOT NULL,
        policy_tag TEXT NOT NULL,
        ticket_json TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS rollback_audit_issuances (
        order_id TEXT PRIMARY KEY,
        ticket_id TEXT NOT NULL,
        certificate_id TEXT NOT NULL UNIQUE,
        caliber TEXT NOT NULL,
        mode TEXT NOT NULL,
        verdict TEXT NOT NULL,
        represents_final_state INTEGER NOT NULL,
        coverage_complete INTEGER NOT NULL,
        watermark_json TEXT NOT NULL,
        boundary_json TEXT NOT NULL,
        report_checksum TEXT NOT NULL,
        passed INTEGER NOT NULL,
        report_json TEXT NOT NULL,
        created_at_ms INTEGER NOT NULL
    );

    CREATE INDEX IF NOT EXISTS idx_rollback_audit_issuances_ticket
        ON rollback_audit_issuances(ticket_id);
    """

    def __init__(self, data_dir: Path | str) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir = self.data_dir / "manifests"
        self.manifests_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "shard_ledger.db"
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured with WAL mode and Row factory."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    @contextmanager
    def transaction(self, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        """Execute statements inside an explicit SQLite transaction."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.transaction(immediate=True) as conn:
            for stmt in self.SCHEMA_SQL.strip().split(";"):
                cleaned = stmt.strip()
                if cleaned:
                    conn.execute(cleaned)
            now_ms = int(time.time() * 1000)
            conn.execute(
                """
                INSERT OR IGNORE INTO cache_control (
                    scope_key, cache_epoch, policy_digest, updated_at_ms, last_reason
                ) VALUES ('global', 1, 'init', ?, 'bootstrap')
                """,
                (now_ms,),
            )

    def read_cache_state(self, scope_key: str = "global") -> dict[str, Any]:
        """Read current cache invalidation epoch and policy digest."""
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT scope_key, cache_epoch, policy_digest, updated_at_ms, last_reason "
                "FROM cache_control WHERE scope_key = ?",
                (scope_key,),
            ).fetchone()
            if row is None:
                return {
                    "scope_key": scope_key,
                    "cache_epoch": 1,
                    "policy_digest": "init",
                    "updated_at_ms": 0,
                    "last_reason": "default",
                }
            return dict(row)
        finally:
            conn.close()

    def bump_cache_epoch(
        self,
        reason: str,
        policy_digest: str,
        scope_key: str = "global",
        conn: sqlite3.Connection | None = None,
    ) -> int:
        """Atomically increment cache epoch so downstream query caches invalidate."""
        now_ms = int(time.time() * 1000)
        if conn is not None:
            conn.execute(
                """
                INSERT INTO cache_control (scope_key, cache_epoch, policy_digest, updated_at_ms, last_reason)
                VALUES (?, 2, ?, ?, ?)
                ON CONFLICT(scope_key) DO UPDATE SET
                    cache_epoch = cache_control.cache_epoch + 1,
                    policy_digest = excluded.policy_digest,
                    updated_at_ms = excluded.updated_at_ms,
                    last_reason = excluded.last_reason
                """,
                (scope_key, policy_digest, now_ms, reason),
            )
            row = conn.execute(
                "SELECT cache_epoch FROM cache_control WHERE scope_key = ?",
                (scope_key,),
            ).fetchone()
            return int(row["cache_epoch"])
        with self.transaction(immediate=True) as local_conn:
            return self.bump_cache_epoch(reason, policy_digest, scope_key, conn=local_conn)

    def manifest_path_for(self, shard_key: str, generation_id: str) -> Path:
        """Compute deterministic filesystem path for a shard generation manifest."""
        safe_shard = shard_key.replace("/", "_").replace(":", "_")
        safe_gen = generation_id.replace("/", "_").replace(":", "_")
        return self.manifests_dir / f"{safe_shard}__{safe_gen}.json"
