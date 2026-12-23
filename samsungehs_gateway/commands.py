"""Validate, audit and optionally publish DHW requests."""

import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Annotated
from urllib.parse import quote
from uuid import uuid4

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

from .registers import RegisterStore

_LOGGER = logging.getLogger(__name__)
ENDPOINT = "dhw/target"
INDOOR = "200000"
TARGET = 0x4235
Publisher = Callable[[float, int, Callable[[], None]], bool]


def _half_degree(value: float) -> float:
    if not (value * 2).is_integer():
        raise ValueError("DHW temperatures must use 0.5 °C increments")
    return value


DhwTemperature = Annotated[float, Field(strict=True, ge=30, le=70), AfterValidator(_half_degree)]


class TargetRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    temperature: DhwTemperature
    expected_temperature: DhwTemperature


class PublishBlocked(Exception):
    """The gateway refused the request before handing it to MQTT."""


class TargetReached(Exception):
    """Telemetry reached the requested value while waiting for the bus."""


def live_writes() -> bool:
    mode = os.getenv("WRITE_MODE", "simulated")
    if mode not in ("simulated", "live"):
        raise ValueError("WRITE_MODE must be simulated or live")
    return mode == "live"


def _allowlist(name: str) -> set[str]:
    raw = os.getenv(name, "")
    if not raw:
        return set()
    values = {entry.strip() for entry in raw.split(",")}
    if "" in values or any("*" in value for value in values):
        raise ValueError(f"Invalid {name} allowlist")
    return values


def command_result(row: sqlite3.Row) -> dict:
    """Public command fields shared by HTTP and MQTT; omit account information."""
    result = {
        "command_id": row["command_id"],
        "endpoint": row["endpoint"],
        "status": row["status"],
        "created_at": row["created_at"],
        "expected_value": row["expected_value"],
        "requested_value": row["requested_value"],
        "unit": "°C",
        "validated": row["status"] != "rejected",
        "transmitted": row["status"] == "published",
    }
    if row["packet_number"] is not None:
        result["packet_number"] = row["packet_number"]
        result["equipment_confirmed"] = row["verification"] == "confirmed"
        if row["verification"]:
            result["verification"] = row["verification"]
            result["attempts"] = row["attempts"]
            if row["verification"] == "failed":
                result["alert"] = "dhw_target_verification_failed"
        if row["status"] in ("unknown", "publishing"):
            result["transmitted"] = None
        if row["status"] == "unknown":
            result["alert"] = "dhw_target_delivery_unknown"
        if row["published_at"]:
            result["published_at"] = row["published_at"]
    if row["previous_value"] is not None:
        result["previous_value"] = row["previous_value"]
    if row["error"]:
        result["detail"] = row["error"]
    return result


class DhwCommands:
    def __init__(
        self, store: RegisterStore, connected: Callable[[], bool],
        publish: Publisher | None,
        on_status: Callable[[sqlite3.Row], None] | None = None,
    ):
        self.store = store
        self.connected = connected
        self.on_status = on_status
        live = live_writes()
        if live and publish is None:
            raise ValueError("Live mode requires an MQTT publisher")
        self.publish = publish if live else None
        endpoints = _allowlist("WRITABLE_ENDPOINTS")
        if endpoints - {ENDPOINT}:
            raise ValueError("Only dhw/target is supported in WRITABLE_ENDPOINTS")
        self.enabled = ENDPOINT in endpoints
        self.users = _allowlist("WRITE_USERS")
        self.minimum = int(os.getenv("DHW_TARGET_MIN", "45"))
        self.maximum = int(os.getenv("DHW_TARGET_MAX", "55"))
        self.max_change = int(os.getenv("DHW_TARGET_MAX_CHANGE", "5"))
        self.max_age = int(os.getenv("WRITE_STATE_MAX_AGE", "60"))
        self.cooldown = int(os.getenv("WRITE_COOLDOWN", "60"))
        self.verify_timeout = int(os.getenv("WRITE_VERIFY_TIMEOUT", "90"))
        self.retries = int(os.getenv("WRITE_VERIFY_RETRIES", "2"))
        self._stopping = False
        self._worker: threading.Thread | None = None
        if self.verify_timeout <= 0 or not 0 <= self.retries <= 5:
            raise ValueError("Invalid verification timeout or retry count")
        if not 30 <= self.minimum <= self.maximum <= 70:
            raise ValueError("DHW target limits must be ordered within 30..70")
        if not 1 <= self.max_change <= 40 or self.max_age <= 0 or self.cooldown <= 0:
            raise ValueError("Invalid DHW change, freshness or cooldown limit")

    def record(self, username: str, request: TargetRequest) -> sqlite3.Row:
        row = self._reserve(username, request)
        if row["status"] == "simulated":
            self._log_request(row, request)
        if self.on_status:
            self.on_status(row)
        if self.publish is None or row["status"] != "publishing":
            return row

        # The committed reservation blocks other changes while Paho handles the send.
        # Never hold the register lock while waiting for the MQTT network thread.
        try:
            published = self._send(row, request)
        except TargetReached:
            status, code, error = "no_change", 200, None
        except PublishBlocked as exc:
            status, code, error = "rejected", 503, str(exc)
        else:
            if published:
                status, code, error = "published", 202, None
            else:
                status, code, error = "unknown", 503, "MQTT publish not confirmed locally; not retried"
        finished_at = datetime.now(timezone.utc).isoformat()
        published_at = finished_at if status == "published" else None
        with self.store.command_transaction() as db:
            row = db.execute("""
                UPDATE commands SET status = ?, http_status = ?, published_at = ?, error = ?,
                    verification = ?, attempts = 1, retry_at = ?,
                    packet_number = CASE WHEN ? = 'no_change' THEN NULL ELSE packet_number END
                WHERE command_id = ? RETURNING *
            """, (
                status, code, published_at, error, "pending" if published_at else None,
                finished_at if status == "unknown" else None, status, row["command_id"],
            )).fetchone()
        if row["status"] == "published":
            self._log_request(row, request)
        if self.on_status:
            self.on_status(row)
        if published_at:
            self._worker = threading.Thread(target=self._verify, args=(row, request), name="dhw-verifier")
            self._worker.start()
        return row

    def _send(self, row: sqlite3.Row, request: TargetRequest) -> bool:
        assert self.publish is not None

        def recheck() -> None:
            if self._stopping:
                raise PublishBlocked("Gateway stopping")
            try:
                with self.store.watch_registers() as db:
                    target, current = self._target(db)
                    now = datetime.now(timezone.utc)
                    if (target is not None and current == request.temperature
                            and self.store.fresh(target, now, self.max_age)):
                        raise TargetReached
                    _, error = self._validate(db, request, target, current, now, reserved=True)
                    if error:
                        raise PublishBlocked(error)
                    if target is None or target["last_changed"] > row["created_at"]:
                        raise PublishBlocked("DHW target changed while waiting for the bus")
            except sqlite3.Error as exc:
                raise PublishBlocked("Cannot recheck DHW target before transmission") from exc

        return self.publish(request.temperature, row["packet_number"], recheck)

    def stop(self) -> None:
        with self.store.observations:
            self._stopping = True
            self.store.observations.notify_all()
        if self._worker:
            self._worker.join()

    def _verify(self, row: sqlite3.Row, request: TargetRequest) -> None:
        try:
            self._verify_attempts(row, request)
        except sqlite3.Error:
            _LOGGER.exception("DHW verification storage failure for %s; retries stopped", row["command_id"])
            if not self.store.closed:
                try:
                    self._finish(row, "Verification storage failure; retries stopped")
                except sqlite3.Error:
                    _LOGGER.exception("Cannot persist verification failure for %s", row["command_id"])

    def _wait_for_readback(
        self, row: sqlite3.Row, request: TargetRequest,
    ) -> tuple[sqlite3.Row | None, str | None]:
        """Reserve a retry under the observation lock or return a terminal result."""
        started = time.monotonic()
        deadline = started + self.verify_timeout
        retry_at = started + self.cooldown
        with self.store.watch_registers() as db:
            while not self._stopping and not self.store.closed:
                target, current = self._target(db)
                if target is None:
                    return None, "Missing or ambiguous indoor DHW target"
                now = datetime.now(timezone.utc)
                tick = time.monotonic()
                if (target["last_seen"] <= row["published_at"]
                        or not self.store.fresh(target, now, self.max_age)):
                    if tick >= deadline:
                        return None, "Timed out waiting for fresh indoor DHW target"
                    self.store.observations.wait(deadline - tick)
                    continue
                if current == request.temperature:
                    return None, None
                if current != request.expected_temperature:
                    return None, f"Unexpected DHW target {current} °C; not retried"
                if target["last_changed"] > row["created_at"]:
                    return None, "DHW target changed and reverted; not retried"
                if row["attempts"] > self.retries:
                    return None, f"DHW target unchanged at {current} °C; retries exhausted"
                if tick < retry_at:
                    self.store.observations.wait(retry_at - tick)
                    continue
                _, error = self._validate(db, request, target, current, now, reserved=True)
                if error:
                    return None, error
                with db:
                    retry = db.execute("""
                        UPDATE commands SET packet_number = (packet_number + 1) % 256,
                            attempts = attempts + 1, retry_at = ? WHERE command_id = ? RETURNING *
                    """, (now.isoformat(), row["command_id"])).fetchone()
                return retry, None
        return None, "Verification interrupted"

    def _verify_attempts(self, row: sqlite3.Row, request: TargetRequest) -> None:
        assert self.publish is not None
        while True:
            retry, error = self._wait_for_readback(row, request)
            if self._stopping or self.store.closed:
                return
            if retry is None:
                break
            try:
                published = self._send(retry, request)
            except (TargetReached, PublishBlocked) as exc:
                # No frame was queued. Keep the last actual attempt in the audit record.
                with self.store.command_transaction() as db:
                    db.execute("""
                        UPDATE commands SET packet_number = ?, attempts = ?, retry_at = ?
                        WHERE command_id = ?
                    """, (row["packet_number"], row["attempts"], row["retry_at"], row["command_id"]))
                error = None if isinstance(exc, TargetReached) else str(exc)
                break
            finished_at = datetime.now(timezone.utc).isoformat()
            with self.store.command_transaction() as db:
                row = db.execute("""
                    UPDATE commands SET retry_at = ?, published_at = COALESCE(?, published_at)
                    WHERE command_id = ? RETURNING *
                """, (finished_at, finished_at if published else None, row["command_id"])).fetchone()
            if not published:
                error = "MQTT retry delivery unknown; not retried again"
                break
            if self.on_status:
                self.on_status(row)
        self._finish(row, error)

    def _finish(self, row: sqlite3.Row, error: str | None) -> None:
        with self.store.command_transaction() as db:
            row = db.execute("""
                UPDATE commands SET verification = ?, error = ? WHERE command_id = ? RETURNING *
            """, ("failed" if error else "confirmed", error, row["command_id"])).fetchone()
        if error:
            _LOGGER.error("DHW command %s requested %s °C: %s", row["command_id"], row["requested_value"], error)
        if self.on_status:
            self.on_status(row)

    def _log_request(self, row: sqlite3.Row, request: TargetRequest) -> None:
        path = self.store.path.with_name("commands.log")
        mode = "real" if row["status"] == "published" else "simulated"
        user = quote(row["username"], safe="@+")
        line = (
            f"{row['created_at']} [{mode}] [{user}] [/v1/{row['endpoint']}] "
            f"[{request.model_dump_json()}]\n"
        )
        try:
            with open(path, "a", encoding="utf-8", opener=lambda p, flags: os.open(p, flags, 0o600)) as log:
                log.write(line)
        except OSError:
            _LOGGER.exception("Cannot append command %s to %s", row["command_id"], path)

    @staticmethod
    def _target(db: sqlite3.Connection) -> tuple[sqlite3.Row | None, float | None]:
        rows = db.execute("SELECT * FROM registers WHERE message_id = ?", (TARGET,)).fetchall()
        target = rows[0] if len(rows) == 1 and rows[0]["source"] == INDOOR else None
        return target, json.loads(target["value"]) if target is not None else None

    def _reserve(self, username: str, request: TargetRequest) -> sqlite3.Row:
        with self.store.command_transaction() as db:
            now = datetime.now(timezone.utc)
            target, current = self._target(db)
            code, error = self._validate(db, request, target, current, now)
            packet_number = None
            if error:
                status = "rejected"
            elif current == request.temperature:
                status = "no_change"
            elif self.publish is None:
                status = "simulated"
            else:
                last = db.execute("""
                    SELECT packet_number FROM commands WHERE packet_number IS NOT NULL
                    ORDER BY rowid DESC LIMIT 1
                """).fetchone()
                packet_number = (last["packet_number"] + 1) % 256 if last else 0
                status = "publishing"
            command_id = uuid4().hex
            return db.execute("""
                INSERT INTO commands (
                    command_id, username, endpoint, source_address, message_id,
                    expected_value, requested_value, previous_value, created_at, status, http_status, error,
                    packet_number
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *
            """, (
                command_id, username, ENDPOINT, INDOOR, TARGET,
                request.expected_temperature, request.temperature, current, now.isoformat(),
                status, code, error, packet_number,
            )).fetchone()

    def _validate(
        self, db: sqlite3.Connection, request: TargetRequest, target: sqlite3.Row | None,
        current: float | None, now: datetime, *, reserved: bool = False,
    ) -> tuple[int, str | None]:
        if not self.minimum <= request.temperature <= self.maximum:
            return 422, f"Target must be between {self.minimum} and {self.maximum} °C"
        if not self.connected():
            return 503, "MQTT disconnected"
        if target is None or current is None:
            return 409, "Missing or ambiguous indoor DHW target"
        if not self.store.fresh(target, now, self.max_age):
            return 409, "DHW target is stale or unconfirmed"
        if current != request.expected_temperature:
            return 409, "DHW target differs from expected_temperature"
        if abs(current - request.temperature) > self.max_change:
            return 422, "Requested change exceeds DHW_TARGET_MAX_CHANGE"
        if current != request.temperature and not reserved:
            if db.execute("SELECT 1 FROM commands WHERE status = 'publishing' LIMIT 1").fetchone():
                return 409, "Another MQTT publish is in progress"
            last = db.execute("""
                SELECT MAX(COALESCE(published_at, created_at), COALESCE(retry_at, created_at)) AS sent_at,
                       verification FROM commands
                WHERE endpoint = ? AND status IN ('simulated', 'published', 'unknown')
                ORDER BY created_at DESC LIMIT 1
            """, (ENDPOINT,)).fetchone()
            if last and (now - datetime.fromisoformat(last["sent_at"])).total_seconds() < self.cooldown:
                return 429, "DHW target cooldown active"
            if last and last["verification"] == "pending":
                return 409, "DHW target verification in progress"
        return 200, None
