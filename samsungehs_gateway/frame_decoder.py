"""FrameDecoder: maps NASA message IDs to named sensor values."""

from __future__ import annotations

import logging
import struct
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .frame_parser import ParsedPacket

_LOGGER = logging.getLogger(__name__)

# 1.1: power/energy messages emit raw W / Wh (1.0 applied an incorrect ×0.1 scale)
VERSION = 1.1

# Data type constants (from protocol)
DATA_TYPE_NOTIFICATION = 4
DATA_TYPE_RESPONSE = 5

# Packet type
PACKET_TYPE_NORMAL = 1

# Address name mapping
ADDRESS_NAMES: dict[str, str] = {
    "100000": "outdoor_unit",
    "200000": "indoor_unit",
    "b000ff": "broadcast",
    "b300ff": "thermostat",
}


@dataclass(frozen=True)
class MessageDef:
    """Definition of a known NASA message."""

    name: str
    decode: str  # "temp", "power", "energy", "float", "int", "bool", "enum", "str"
    arithmetic: float = 1.0
    signed: bool = True
    unit: str = ""


# fmt: off
# Sensor message registry — maps message ID to output field name + decode method.
MESSAGE_REGISTRY: dict[int, MessageDef] = {
    # ── Outdoor temperatures ──
    0x8204: MessageDef("outdoor_temperature",           "temp"),
    0x820A: MessageDef("condenser_in_temperature",      "temp"),
    0x8218: MessageDef("eva_in_temperature",            "temp"),
    0x821A: MessageDef("suction_temperature",           "temp"),
    0x8223: MessageDef("discharge_target_temperature",  "temp"),
    0x82DE: MessageDef("condenser_out_temperature",     "temp"),
    0x82DF: MessageDef("tw1_temperature",               "temp"),
    0x82E0: MessageDef("tw2_temperature",               "temp"),
    0x82E7: MessageDef("eva_out_temperature",           "temp"),

    # ── Outdoor mechanical ──
    0x8229: MessageDef("eev_position",                  "int", signed=False, unit="steps"),
    0x8237: MessageDef("target_compressor_frequency",   "int", signed=False, unit="Hz"),
    0x8238: MessageDef("compressor_frequency",          "int", signed=False, unit="Hz"),
    0x823D: MessageDef("fan_1_speed",                   "int", signed=False, unit="RPM"),
    0x823E: MessageDef("fan_2_speed",                   "int", signed=False, unit="RPM"),

    # ── Outdoor power / energy (raw values are W / Wh) ──
    0x8413: MessageDef("power_usage",                   "power", unit="W"),
    0x8414: MessageDef("energy_consumption",            "energy", unit="Wh"),

    # ── Indoor temperatures ──
    0x4235: MessageDef("dhw_target_temperature",        "temp"),
    0x4236: MessageDef("return_water_temperature",      "temp"),
    0x4237: MessageDef("dhw_tank_temperature",          "temp"),
    0x4238: MessageDef("leaving_water_temperature",     "temp"),
    0x4247: MessageDef("flow_set_point_temperature",    "temp"),
    0x4248: MessageDef("water_law_target_temperature",  "temp"),
    0x427C: MessageDef("compressor_dhw_standard_temperature", "float", arithmetic=0.1, signed=True, unit="°C"),

    # ── Indoor sensors ──
    0x42E9: MessageDef("flow_rate",                     "float", arithmetic=0.1, signed=False, unit="L/min"),
    0x40C4: MessageDef("water_pump_speed",              "int", signed=False, unit="%"),

    # ── Indoor power / energy (raw values are W / Wh) ──
    0x4426: MessageDef("power_generation",              "power", unit="W"),
    0x4427: MessageDef("energy_generation",             "energy", unit="Wh"),

    # ── Indoor timing ──
    0x4263: MessageDef("dhw_min_operating_time",        "float", arithmetic=0.1, signed=True, unit="min"),
    0x4264: MessageDef("dhw_max_operating_time",        "float", arithmetic=0.1, signed=True, unit="min"),

    # ── Error ──
    0x0202: MessageDef("error_code",                    "str"),
}
# fmt: on

# Message IDs used for frame type classification
_MAIN_INDICATORS = {0x8237, 0x8238}     # compressor frequency
_DHW_INDICATORS = {0x4263, 0x4264}      # DHW timers
_DHW_TEMPERATURES = {0x4235, 0x4237}
_ERROR_CODE_NONE = "ffff"


def _detect_frame_type(
    raw_length: int,
    message_ids: set[int],
    payload_fields: dict[str, Any],
) -> str:
    """Infer frame type from packet length and content."""
    # Error frame if error_code has a real value
    error_code = payload_fields.get("error_code")
    if error_code is not None and error_code != _ERROR_CODE_NONE:
        return "error"

    if raw_length < 25:
        return "dhw" if message_ids & _DHW_TEMPERATURES else "heartbeat"
    if raw_length < 40:
        return "mode"
    if raw_length < 55:
        return "energy"
    # length >= 55 — classify by content
    if message_ids & _MAIN_INDICATORS:
        return "main"
    if message_ids & _DHW_INDICATORS:
        return "dhw"
    if raw_length >= 55:
        return "main"
    return "unknown"


def _decode_value(msg_def: MessageDef, payload: bytes) -> Any:
    """Decode raw payload bytes to a Python value."""
    if not payload:
        return None

    n = len(payload)
    try:
        if msg_def.decode == "temp":
            # BasicTemperatureMessage: signed 16-bit BE * 0.1
            raw = struct.unpack(">h", payload)[0]
            return round(raw * 0.1, 1)

        if msg_def.decode in ("power", "energy"):
            # LVAR wattmeter messages carry integer W (power) or Wh (energy)
            raw = int.from_bytes(payload, "big", signed=True)
            return round(raw * msg_def.arithmetic, 2)

        if msg_def.decode == "float":
            fmt = {1: ">b", 2: ">h", 4: ">l"} if msg_def.signed else {1: ">B", 2: ">H", 4: ">L"}
            f = fmt.get(n)
            if f is None:
                return None
            raw = struct.unpack(f, payload)[0]
            return round(raw * msg_def.arithmetic, 2)

        if msg_def.decode == "int":
            return int.from_bytes(payload, "big", signed=msg_def.signed)

        if msg_def.decode == "bool":
            return bool(payload[0])

        if msg_def.decode == "enum":
            return payload[0]

        if msg_def.decode == "str":
            return payload.hex()

    except (struct.error, IndexError, ValueError) as exc:
        _LOGGER.debug("Decode error for %s: %s", msg_def.name, exc)
        return None

    return payload.hex()


def is_telemetry(packet: ParsedPacket) -> bool:
    return (
        isinstance(packet, ParsedPacket)
        and packet.packet_type == PACKET_TYPE_NORMAL
        and packet.data_type in (DATA_TYPE_NOTIFICATION, DATA_TYPE_RESPONSE)
        and packet.crc_ok
    )


class FrameDecoder:
    """Decodes parsed NASA packets into structured dicts."""

    def __init__(self) -> None:
        self._state: dict[str, dict[str, Any]] = {}

    def decode(self, packet: ParsedPacket) -> dict[str, Any] | None:
        """Decode a ParsedPacket into a JSON-serialisable dict.

        Returns None if the packet contains no known messages.
        """
        if not is_telemetry(packet):
            return None

        payload_fields: dict[str, Any] = {}
        message_ids: set[int] = set()
        for msg in packet.messages:
            # Standalone DHW notifications are shorter than the heartbeat cutoff.
            if msg.message_id in _DHW_TEMPERATURES:
                if not packet.complete:
                    continue
            elif packet.raw_length < 25:
                continue
            message_ids.add(msg.message_id)
            msg_def = MESSAGE_REGISTRY.get(msg.message_id)
            if msg_def is None:
                continue
            value = _decode_value(msg_def, msg.raw_payload)
            if value is not None:
                payload_fields[msg_def.name] = value

        if not payload_fields:
            return None

        frame_type = _detect_frame_type(packet.raw_length, message_ids, payload_fields)

        # Omit error_code when no error is active
        clearing_error = payload_fields.get("error_code") == _ERROR_CODE_NONE
        if clearing_error:
            del payload_fields["error_code"]

        # Merge into per-device state
        device_key = ADDRESS_NAMES.get(packet.source, packet.source)
        if device_key not in self._state:
            self._state[device_key] = {}
        self._state[device_key].update(payload_fields)
        # Device explicitly reported no error — clear from state too
        if clearing_error:
            self._state[device_key].pop("error_code", None)

        return {
            "version": VERSION,
            "source": ADDRESS_NAMES.get(packet.source, packet.source),
            "destination": ADDRESS_NAMES.get(packet.destination, packet.destination),
            "frame_type": frame_type,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "raw_length": packet.raw_length,
            "payload": dict(self._state[device_key]),
        }

    def get_state(self, device: str | None = None) -> dict[str, Any]:
        """Return current merged state, optionally for a specific device."""
        if device:
            return dict(self._state.get(device, {}))
        return {k: dict(v) for k, v in self._state.items()}
