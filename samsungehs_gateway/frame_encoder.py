"""Transport-independent DHW request encoding."""

import binascii
import struct

from pydantic import TypeAdapter

from .commands import DhwTemperature, INDOOR, TARGET
from .frame_parser import ETX, STX, FrameParser

JIG_SOURCE = "8000ff"
_TEMPERATURE = TypeAdapter(DhwTemperature)


def _request(source: str, temperature: float, packet_number: int) -> bytes:
    if type(packet_number) is not int or not 0 <= packet_number <= 255:
        raise ValueError("Packet number must be an integer from 0 to 255")
    tenths = int(_TEMPERATURE.validate_python(temperature) * 10)
    # Information bit + version 2, normal/request, one signed variable.
    data = bytes.fromhex(source + INDOOR) + struct.pack(
        ">BBBBHh", 0xC0, 0x13, packet_number, 1, TARGET, tenths,
    )
    return (
        struct.pack(">BH", STX, len(data) + 4)
        + data
        + struct.pack(">HB", binascii.crc_hqx(data, 0), ETX)
    )


def encode_dhw_target(temperature: float, packet_number: int) -> bytes:
    """Use Sentinel's JIG request identity, never the Wi-Fi kit's."""
    return _request(JIG_SOURCE, temperature, packet_number)


def verify_captured_request(raw: bytes) -> None:
    """Compare with the original source internally, without returning a replay frame."""
    packet = FrameParser.parse(raw)
    if (
        packet is None or not packet.crc_ok or not packet.complete
        or packet.packet_type != 1 or packet.data_type != 3
        or packet.destination != INDOOR or len(packet.messages) != 1
        or packet.messages[0].message_id != TARGET
    ):
        raise ValueError("Expected a complete single-target DHW request to the indoor unit")
    temperature = int.from_bytes(packet.messages[0].raw_payload, "big", signed=True) / 10
    if _request(packet.source, temperature, packet.packet_number) != raw:
        raise ValueError("Encoded DHW request differs from captured bytes")
