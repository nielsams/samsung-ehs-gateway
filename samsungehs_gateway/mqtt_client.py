"""MQTTClient: subscribes to raw frames and publishes decoded JSON."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from typing import Any

import paho.mqtt.client as mqtt

from .commands import INDOOR, TARGET, PublishBlocked, command_result, live_writes
from .frame_buffer import FrameBuffer
from .frame_decoder import FrameDecoder, is_telemetry
from .frame_encoder import JIG_SOURCE, encode_dhw_target
from .frame_parser import FrameParser
from .registers import RegisterStore

_LOGGER = logging.getLogger(__name__)

# Defaults
DEFAULT_MQTT_PORT = 1883
DEFAULT_TOPIC_RAW = "heatpump/raw"
DEFAULT_TOPIC_DECODED = "heatpump/decoded"
DEFAULT_MESSAGE_EXPIRY = 3600
DEFAULT_BROADCAST_INTERVAL = 10
BUS_QUIET_SECONDS = 0.250
BUS_WAIT_SECONDS = 10
BOUNDARY_SLACK_SECONDS = 0.025


class MQTTClient:
    """MQTT client that bridges raw NASA frames to decoded JSON."""

    def __init__(self, store: RegisterStore) -> None:
        self._store = store
        self._host = os.environ.get("MQTT_HOST", "localhost")
        self._port = int(os.environ.get("MQTT_PORT", str(DEFAULT_MQTT_PORT)))
        self._user = os.environ.get("MQTT_USER", "")
        self._password = os.environ.get("MQTT_PASSWORD", "")
        self._topic_raw = os.environ.get("MQTT_TOPIC_RAW", DEFAULT_TOPIC_RAW)
        self._topic_decoded = os.environ.get("MQTT_TOPIC_DECODED", DEFAULT_TOPIC_DECODED)
        self._topic_status = os.getenv("MQTT_TOPIC_COMMAND_STATUS", "/heatpump/command-status")
        self._topic_command = os.getenv("MQTT_TOPIC_COMMAND", "") if live_writes() else None
        self._target_seen = threading.Event()
        self._service_tool_seen = threading.Event()
        self._bus = threading.Condition()
        self._last_raw: float | None = None
        self._awaiting_ack: tuple[int, float] | None = None
        if self._topic_status == os.getenv("MQTT_TOPIC_COMMAND"):
            raise ValueError("MQTT command and status topics must be distinct")
        for name, topic in (
            ("MQTT_TOPIC_COMMAND_STATUS", self._topic_status),
            ("MQTT_TOPIC_COMMAND", self._topic_command),
        ):
            if topic is None:
                continue
            if (not topic.strip() or topic != topic.strip() or any(c in topic for c in "+#\0")
                    or len(topic.encode()) > 65535):
                raise ValueError(f"{name} must be an exact MQTT topic")
            if topic == self._topic_decoded or mqtt.topic_matches_sub(self._topic_raw, topic):
                raise ValueError(f"{name} topic must be isolated from raw and decoded topics")
        self._message_expiry = int(os.environ.get("DECODED_MESSAGE_EXPIRY", str(DEFAULT_MESSAGE_EXPIRY)))
        self._broadcast_interval = float(os.environ.get("BROADCAST_INTERVAL", str(DEFAULT_BROADCAST_INTERVAL)))

        self._buffer = FrameBuffer()
        self._parser = FrameParser()
        self._decoder = FrameDecoder()
        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
        self._client.max_queued_messages_set(100)
        self._stop = threading.Event()
        self._publisher = threading.Thread(target=self._publish_loop, name="mqtt-publisher")

        # Throttle buffer: (source, frame_type) → latest decoded dict
        self._pending: dict[tuple[str, str], dict[str, Any]] = {}
        self._pending_lock = threading.Lock()

    def _on_connect(self, client: mqtt.Client, userdata: object, flags: mqtt.ConnectFlags, rc: mqtt.ReasonCode, properties: mqtt.Properties | None = None) -> None:
        if rc == 0:
            _LOGGER.info("Connected to MQTT broker at %s:%d", self._host, self._port)
            client.subscribe(self._topic_raw)
            _LOGGER.info("Subscribed to %s", self._topic_raw)
            self._store.notify_recovered(self.publish_status)
        else:
            _LOGGER.error("MQTT connection failed: %s", rc)

    def _on_disconnect(self, client: mqtt.Client, userdata: object, flags: mqtt.DisconnectFlags, rc: mqtt.ReasonCode, properties: mqtt.Properties | None = None) -> None:
        self._buffer.reset()
        with self._bus:
            self._target_seen.clear()
            self._last_raw = None
            self._awaiting_ack = None
            self._bus.notify_all()
        if not self._stop.is_set():
            _LOGGER.warning("Disconnected from MQTT broker (rc=%s), will auto-reconnect", rc)

    def _on_message(self, client: mqtt.Client, userdata: object, msg: mqtt.MQTTMessage) -> None:
        if self._topic_command and not msg.retain:
            # Even corrupt packets and partial frames indicate bus activity.
            with self._bus:
                self._last_raw = time.monotonic()
                self._bus.notify_all()
        try:
            payload = msg.payload
            _LOGGER.debug(
                "Received message on %s (%d bytes, first 40: %s)",
                msg.topic, len(payload), payload[:40],
            )
            # A retained fragment must never become part of a fresh observation.
            buffer = FrameBuffer() if msg.retain else self._buffer
            packets = buffer.add(payload)
            _LOGGER.debug("Extracted %d packet(s) from buffer", len(packets))
            for raw_packet in packets:
                parsed = self._parser.parse(raw_packet)
                if parsed is None:
                    _LOGGER.debug("Parser rejected packet (%d bytes)", len(raw_packet))
                    continue
                if not msg.retain:
                    if (parsed.crc_ok and parsed.complete and parsed.packet_type == 1
                            and parsed.data_type == 6 and not parsed.messages
                            and parsed.source == INDOOR and parsed.destination == JIG_SOURCE):
                        with self._bus:
                            ack = self._awaiting_ack
                            if ack and ack[0] == parsed.packet_number and time.monotonic() - ack[1] < 5:
                                self._awaiting_ack = None
                                _LOGGER.info("DHW ACK packet=%d after %.1f ms", ack[0],
                                             (time.monotonic() - ack[1]) * 1000)
                    if self._topic_command and parsed.crc_ok and parsed.source.startswith("80"):
                        self._service_tool_seen.set()
                        _LOGGER.error("Service tool traffic detected; blocking commands until restart")
                    try:
                        self._store.observe(parsed)
                        if (
                            self._topic_command and parsed.source == INDOOR and parsed.complete
                            and is_telemetry(parsed)
                            and any(message.message_id == TARGET for message in parsed.messages)
                        ):
                            self._target_seen.set()
                    except sqlite3.Error:
                        self._target_seen.clear()
                        _LOGGER.exception("Unable to persist registers; continuing MQTT decoding")
                decoded = self._decoder.decode(parsed)
                if decoded is None:
                    _LOGGER.debug(
                        "Decoder returned nothing for packet from %s (%d messages, IDs: %s)",
                        parsed.source, len(parsed.messages),
                        [hex(m.message_id) for m in parsed.messages],
                    )
                    continue

                if self._broadcast_interval <= 0:
                    self._publish(client, decoded)
                else:
                    key = (decoded["source"], decoded["frame_type"])
                    with self._pending_lock:
                        self._pending[key] = decoded
        except Exception:
            _LOGGER.exception("Error processing MQTT message")

    def _publish(self, client: mqtt.Client, decoded: dict[str, Any]) -> None:
        payload_json = json.dumps(decoded, separators=(",", ":"))
        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.MessageExpiryInterval = self._message_expiry
        client.publish(
            self._topic_decoded,
            payload=payload_json,
            retain=True,
            properties=props,
        )
        _LOGGER.debug("Published %s frame for device %s", decoded["frame_type"], decoded["source"])

    def _flush(self, client: mqtt.Client) -> None:
        """Publish all buffered messages and clear the pending buffer."""
        with self._pending_lock:
            batch = dict(self._pending)
            self._pending.clear()
        for decoded in batch.values():
            self._publish(client, decoded)

    def _publish_loop(self) -> None:
        while not self._stop.wait(self._broadcast_interval):
            self._flush(self._client)

    def is_connected(self) -> bool:
        return self._client.is_connected()

    @staticmethod
    def _on_publish(client, userdata, mid, reason_code, properties) -> None:
        if reason_code.is_failure:
            _LOGGER.error("Broker rejected MQTT publish mid=%s: %s", mid, reason_code)

    def publish_status(self, row: sqlite3.Row) -> None:
        """Queue an audit event without waiting for the network or retrying a command."""
        result = command_result(row)
        try:
            info = self._client.publish(
                self._topic_status, payload=json.dumps(result, separators=(",", ":")),
                qos=1, retain=False,
            )
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                _LOGGER.warning("Command status %s: %s", result["command_id"], mqtt.error_string(info.rc))
        except (OSError, RuntimeError, ValueError):
            _LOGGER.exception("Cannot publish command status %s", result["command_id"])

    def _check_transport(self) -> None:
        if not self._topic_command or not self.is_connected() or self._stop.is_set():
            raise PublishBlocked("MQTT command transport not ready")
        if self._service_tool_seen.is_set():
            raise PublishBlocked("Service tool detected; commands blocked until restart")
        if not self._target_seen.is_set():
            raise PublishBlocked("Waiting for a fresh DHW observation after connection or storage failure")

    def _wait_for_boundary(self, after: float, deadline: float) -> float | None:
        # An already long silence may be the end of a gap, just before the next burst.
        while True:
            self._check_transport()
            now = time.monotonic()
            if now >= deadline:
                return None
            boundary = self._last_raw + BUS_QUIET_SECONDS if self._last_raw is not None else after
            if boundary <= after or now > boundary + BOUNDARY_SLACK_SECONDS:
                self._bus.wait(deadline - now)
            elif now < boundary:
                self._bus.wait(min(boundary, deadline) - now)
            else:
                return boundary

    def publish_target(self, temperature: float, packet_number: int, recheck: Callable[[], None]) -> bool:
        """Queue one frame at the next quiet boundary or when the wait expires."""
        payload = encode_dhw_target(temperature, packet_number)
        properties = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        properties.MessageExpiryInterval = 5
        started = time.monotonic()
        deadline = started + BUS_WAIT_SECONDS
        try:
            while True:
                with self._bus:
                    boundary = self._wait_for_boundary(started, deadline)
                    last_raw = self._last_raw
                recheck()
                with self._bus:
                    self._check_transport()
                    now = time.monotonic()
                    if boundary is None:
                        _LOGGER.warning("No quiet Samsung bus window in %gs; sending DHW packet %d anyway",
                                        BUS_WAIT_SECONDS, packet_number)
                    elif self._last_raw != last_raw or now > boundary + BOUNDARY_SLACK_SECONDS or now >= deadline:
                        continue
                    info = self._client.publish(
                        self._topic_command, payload=payload, qos=0, retain=False, properties=properties,
                    )
                    self._awaiting_ack = (packet_number, now) if info.rc == mqtt.MQTT_ERR_SUCCESS else None
                    break
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                _LOGGER.error("MQTT command publish failed: %s", mqtt.error_string(info.rc))
                return False
            info.wait_for_publish(timeout=2)
            if not info.is_published():
                _LOGGER.error("MQTT command publish timed out")
                return False
        except (OSError, RuntimeError, ValueError):
            _LOGGER.exception("MQTT command publish failed")
            return False
        return True

    def start(self) -> None:
        if self._user:
            self._client.username_pw_set(self._user, self._password)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message
        self._client.on_publish = self._on_publish
        self._client.reconnect_delay_set(min_delay=1, max_delay=30)

        _LOGGER.info(
            "Connecting to MQTT broker at %s:%d (broadcast interval: %gs)",
            self._host, self._port, self._broadcast_interval,
        )
        self._client.on_connect_fail = self._on_connect_fail
        self._client.connect_async(self._host, self._port)
        self._client.loop_start()
        if self._broadcast_interval > 0:
            self._publisher.start()

    def _on_connect_fail(self, client: mqtt.Client, userdata: object) -> None:
        _LOGGER.error("MQTT connection failed; retrying")

    def stop(self) -> None:
        with self._bus:
            self._stop.set()
            self._bus.notify_all()
        if self._publisher.is_alive():
            self._publisher.join()
        self._flush(self._client)
        self._client.disconnect()
        self._client.loop_stop()
