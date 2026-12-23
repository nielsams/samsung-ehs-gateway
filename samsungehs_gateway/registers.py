"""Latest observed NASA registers, independent of merged MQTT snapshots."""

import json
import sqlite3
import threading
from collections.abc import Callable
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .frame_decoder import ADDRESS_NAMES, MESSAGE_REGISTRY, MessageDef, _decode_value, is_telemetry
from .frame_parser import ParsedPacket

# Additional observations must not change the v1.1 MQTT contract.
REGISTERS = {
    **MESSAGE_REGISTRY,
    0x4001: MessageDef("indoor_mode", "enum"),
    0x4065: MessageDef("dhw_power", "enum"),
    0x4066: MessageDef("dhw_mode", "enum"),
    0x4248: MessageDef("heating_offset", "temp"),
}


class RegisterStore:
    def __init__(self, path: str, stale_seconds: int = 300):
        if stale_seconds <= 0:
            raise ValueError("STATE_STALE_SECONDS must be positive")
        self._stale_seconds = stale_seconds
        self.path = Path(path)
        self._lock = threading.Lock()
        self.observations = threading.Condition(self._lock)
        self.closed = False
        self._db = sqlite3.connect(path, check_same_thread=False, timeout=0.25)
        self._db.row_factory = sqlite3.Row
        with self._db:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS registers (
                    source TEXT NOT NULL, message_id INTEGER NOT NULL,
                    value TEXT NOT NULL, previous_value TEXT,
                    last_seen TEXT NOT NULL, last_changed TEXT NOT NULL,
                    confirmed INTEGER NOT NULL,
                    PRIMARY KEY (source, message_id)
                )
            """)
            self._db.execute("UPDATE registers SET confirmed = 0 WHERE confirmed = 1")
            # Rebuild older tables to replace the status constraint and omit legacy keys.
            columns = {row["name"] for row in self._db.execute("PRAGMA table_info(commands)")}
            migrate = bool(columns) and self._db.execute("PRAGMA user_version").fetchone()[0] == 0
            if migrate:
                self._db.execute("ALTER TABLE commands RENAME TO legacy_commands")
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS commands (
                    command_id TEXT PRIMARY KEY, username TEXT NOT NULL,
                    endpoint TEXT NOT NULL,
                    source_address TEXT NOT NULL, message_id INTEGER NOT NULL,
                    expected_value REAL NOT NULL, requested_value REAL NOT NULL,
                    previous_value REAL, created_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN (
                        'simulated', 'no_change', 'rejected', 'publishing', 'published', 'unknown'
                    )),
                    http_status INTEGER NOT NULL, error TEXT,
                    packet_number INTEGER, published_at TEXT
                )
            """)
            if migrate:
                delivery = "packet_number, published_at" if "packet_number" in columns else "NULL, NULL"
                self._db.execute(f"""
                    INSERT INTO commands (
                        command_id, username, endpoint, source_address, message_id,
                        expected_value, requested_value, previous_value, created_at,
                        status, http_status, error, packet_number, published_at
                    )
                    SELECT command_id, username, endpoint, source_address, message_id,
                           expected_value, requested_value, previous_value, created_at,
                           CASE status WHEN 'dry_run' THEN 'simulated'
                                       WHEN 'test_published' THEN 'published' ELSE status END,
                           http_status, error, {delivery}
                    FROM legacy_commands ORDER BY rowid
                """)
                self._db.execute("DROP TABLE legacy_commands")
            if migrate or not columns:
                self._db.execute("PRAGMA user_version = 1")
            for name, kind in (("verification", "TEXT"), ("attempts", "INTEGER"), ("retry_at", "TEXT")):
                if name not in columns or migrate:
                    self._db.execute(f"ALTER TABLE commands ADD COLUMN {name} {kind}")
            self._recovered = self._db.execute("""
                UPDATE commands SET status = 'unknown', http_status = 503,
                    verification = NULL,
                    error = 'Interrupted MQTT publish; delivery unknown, not retried'
                WHERE status = 'publishing' RETURNING *
            """).fetchall()
            self._recovered.extend(self._db.execute("""
                UPDATE commands SET verification = 'failed',
                    error = 'Verification interrupted by restart; not retried'
                WHERE verification = 'pending' RETURNING *
            """).fetchall())
            self._db.execute("""
                CREATE INDEX IF NOT EXISTS commands_cooldown
                ON commands(endpoint, created_at DESC) WHERE status IN ('simulated', 'published', 'unknown')
            """)

    def notify_recovered(self, on_status: Callable[[sqlite3.Row], None]) -> None:
        for row in self._recovered:
            on_status(row)
        self._recovered.clear()

    @contextmanager
    def command_transaction(self):
        """Serialize the observation check and audit record with incoming telemetry."""
        with self._lock, self._db:
            self._db.execute("BEGIN IMMEDIATE")
            yield self._db

    @contextmanager
    def watch_registers(self):
        """Read observations and wait atomically without holding a SQLite transaction."""
        with self.observations:
            yield self._db

    def command(self, username: str, command_id: str) -> sqlite3.Row | None:
        with self._lock:
            return self._db.execute(
                "SELECT * FROM commands WHERE username = ? AND command_id = ?",
                (username, command_id),
            ).fetchone()

    def accepted_commands(self, limit: int, offset: int) -> list[sqlite3.Row]:
        with self._lock:
            return self._db.execute("""
                SELECT created_at, status, username, endpoint, expected_value, requested_value, verification
                FROM commands WHERE status IN ('published', 'simulated')
                ORDER BY rowid DESC LIMIT ? OFFSET ?
            """, (limit, offset)).fetchall()

    def fresh(self, row: sqlite3.Row, now: datetime, max_age: int | None = None) -> bool:
        age = (now - datetime.fromisoformat(row["last_seen"])).total_seconds()
        limit = self._stale_seconds if max_age is None else min(self._stale_seconds, max_age)
        return bool(row["confirmed"]) and 0 <= age < limit

    def close(self) -> None:
        with self.observations:
            self.closed = True
            self.observations.notify_all()
            self._db.close()

    def observe(self, packet: ParsedPacket) -> None:
        if not is_telemetry(packet) or not packet.complete:
            return
        now = datetime.now(timezone.utc).isoformat()
        rows = []
        for message in packet.messages:
            definition = REGISTERS.get(message.message_id)
            if definition is None:
                continue
            value = _decode_value(definition, message.raw_payload)
            if value is not None:
                rows.append((packet.source, message.message_id, json.dumps(value), now, now))
        if not rows:
            return
        with self.observations, self._db:
            self._db.executemany("""
                INSERT INTO registers (source, message_id, value, last_seen, last_changed, confirmed)
                VALUES (?, ?, ?, ?, ?, 1)
                ON CONFLICT(source, message_id) DO UPDATE SET
                    previous_value = CASE WHEN value != excluded.value THEN value ELSE previous_value END,
                    last_changed = CASE WHEN value != excluded.value THEN excluded.last_seen ELSE last_changed END,
                    value = excluded.value, last_seen = excluded.last_seen, confirmed = 1
            """, rows)
            self.observations.notify_all()

    def snapshot(self, ids: set[int] | None = None) -> list[dict]:
        with self._lock:
            rows = self._db.execute("SELECT * FROM registers ORDER BY source, message_id").fetchall()
        now = datetime.now(timezone.utc)
        result = []
        for row in rows:
            message_id = row["message_id"]
            if ids is not None and message_id not in ids:
                continue
            definition = REGISTERS.get(message_id)
            if definition is None:
                continue
            source = row["source"]
            item = {
                "source": ADDRESS_NAMES.get(source, source),
                "address": source,
                "message_id": f"0x{message_id:04X}",
                "name": definition.name,
                "value": json.loads(row["value"]),
                "last_seen": row["last_seen"],
                "last_changed": row["last_changed"],
                "quality": "good" if self.fresh(row, now) else "stale",
            }
            if row["previous_value"] is not None:
                item["previous_value"] = json.loads(row["previous_value"])
            if definition.decode == "temp" or definition.unit:
                item["unit"] = definition.unit or "°C"
            result.append(item)
        return result
