"""FrameParser: validates packet structure and CRC, extracts header and messages."""

from __future__ import annotations

import binascii
import logging
import struct
from dataclasses import dataclass, field

_LOGGER = logging.getLogger(__name__)

STX = 0x32
ETX = 0x34


@dataclass(frozen=True)
class NasaMessage:
    """A single decoded message from a NASA packet."""

    message_id: int
    raw_payload: bytes


@dataclass(frozen=True)
class ParsedPacket:
    """A fully parsed NASA packet."""

    source: str
    destination: str
    packet_type: int
    data_type: int
    packet_number: int
    messages: tuple[NasaMessage, ...] = field(default_factory=tuple)
    crc_ok: bool = True
    raw_length: int = 0
    complete: bool = True


class FrameParser:
    """Parses and validates NASA protocol packets."""

    @staticmethod
    def parse(packet: bytes) -> ParsedPacket | None:
        """Parse a raw packet. Returns None for invalid/corrupt packets."""
        if len(packet) < 16:
            _LOGGER.debug("Packet too short: %d bytes", len(packet))
            return None

        if packet[0] != STX or packet[-1] != ETX:
            _LOGGER.debug("Invalid STX/ETX markers")
            return None

        # CRC validation: computed over bytes[3:-3] (data between size and CRC)
        crc_from_packet = struct.unpack_from(">H", packet, len(packet) - 3)[0]
        packet_data = packet[3:-3]
        crc_computed = binascii.crc_hqx(packet_data, 0)
        crc_ok = crc_computed == crc_from_packet

        if not crc_ok:
            _LOGGER.warning(
                "CRC mismatch: expected 0x%04x, got 0x%04x",
                crc_computed,
                crc_from_packet,
            )

        # Parse header from the data portion (packet[3:])
        data = packet_data
        if len(data) < 10:
            _LOGGER.debug("Data section too short: %d bytes", len(data))
            return None

        source = data[0:3].hex()
        destination = data[3:6].hex()
        # info_byte = data[6]  — available for extension
        type_byte = data[7]
        packet_type = (type_byte & 0xF0) >> 4
        data_type = type_byte & 0x0F
        packet_number = data[8]
        capacity = data[9]

        # Parse messages
        messages: list[NasaMessage] = []
        offset = 10
        for _ in range(capacity):
            if offset + 2 > len(data):
                _LOGGER.debug("Truncated message at offset %d", offset)
                break

            msg_id = struct.unpack(">H", data[offset : offset + 2])[0]
            # Message type from bits 10-9 of the message ID
            msg_type_kind = (msg_id >> 9) & 0x03

            if msg_type_kind == 0:  # Enum: 1 byte
                payload_size = 1
            elif msg_type_kind == 1:  # Variable: 2 bytes
                payload_size = 2
            elif msg_type_kind == 2:  # LongVariable: 4 bytes
                payload_size = 4
            elif msg_type_kind == 3:  # Structure: rest of data
                payload_size = len(data) - offset - 2
            else:
                break

            payload_start = offset + 2
            payload_end = payload_start + payload_size
            if payload_end > len(data):
                _LOGGER.debug("Truncated payload for message 0x%04x", msg_id)
                break

            payload = data[payload_start:payload_end]
            messages.append(NasaMessage(message_id=msg_id, raw_payload=payload))
            offset = payload_end

        return ParsedPacket(
            source=source,
            destination=destination,
            packet_type=packet_type,
            data_type=data_type,
            packet_number=packet_number,
            messages=tuple(messages),
            crc_ok=crc_ok,
            raw_length=len(packet),
            complete=(
                len(messages) == capacity
                and offset == len(data)
                and int.from_bytes(packet[1:3], "big") == len(packet) - 2
            ),
        )
