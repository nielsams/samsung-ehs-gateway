"""Tests for FrameBuffer and FrameParser."""

from __future__ import annotations

import binascii
import struct

import pytest

from samsungehs_gateway.frame_buffer import FrameBuffer, STX, ETX, MAX_PACKET_LEN
from samsungehs_gateway.frame_parser import FrameParser, ParsedPacket, NasaMessage


def _build_packet(data_payload: bytes) -> bytes:
    """Build a valid NASA packet from a data payload (between size and CRC fields).

    Packet layout: STX(1) + Size(2 BE) + data_payload + CRC(2 BE) + ETX(1)
    Size = len(data_payload) + 2(crc) + 1(etx) + 2(size itself)
    Actually: size field = total_length - 2 (STX and ETX are not part of size? No.)
    From the code: expected_packet_len = size_val + 2
    So size_val = len(data) + CRC(2) + ETX(1) + Size(2) ... wait.

    Let me re-derive from the code:
    nasa_client.py: _, packet_len_val = struct.unpack_from(">BH", self._rx_buffer)
                    expected_packet_len = packet_len_val + 2
    So: size_val = expected_total_length - 2
    total = STX(1) + Size(2) + data + CRC(2) + ETX(1) = 6 + len(data)
    size_val = 6 + len(data) - 2 = 4 + len(data)

    CRC is computed over data (bytes[3:-3]).
    """
    crc = binascii.crc_hqx(data_payload, 0)
    size_val = len(data_payload) + 4  # +2 for size field, +2 for CRC (ETX is +1 but already in +2)
    # Recalculate: total = 1(STX) + 2(size) + len(data) + 2(CRC) + 1(ETX) = len(data) + 6
    # size_val = total - 2 = len(data) + 4
    packet = bytearray()
    packet.append(STX)
    packet.extend(struct.pack(">H", size_val))
    packet.extend(data_payload)
    packet.extend(struct.pack(">H", crc))
    packet.append(ETX)
    return bytes(packet)


def _make_data(
    source: bytes = b"\x10\x00\x00",
    dest: bytes = b"\x20\x00\x00",
    info: int = 0xC0,
    pkt_data_type: int = 0x14,  # NORMAL + NOTIFICATION
    pkt_num: int = 0x01,
    capacity: int = 1,
    messages: bytes = b"",
) -> bytes:
    """Build the data section of a NASA packet (between size and CRC)."""
    data = bytearray()
    data.extend(source)
    data.extend(dest)
    data.append(info)
    data.append(pkt_data_type)
    data.append(pkt_num)
    data.append(capacity)
    data.extend(messages)
    return bytes(data)


# ── FrameBuffer tests ──


class TestFrameBuffer:
    def test_single_complete_packet(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")  # temp msg 0x8204, payload 0x00E1
        pkt = _build_packet(data)
        buf = FrameBuffer()
        result = buf.add(pkt)
        assert len(result) == 1
        assert result[0] == pkt

    def test_hex_string_input(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        buf = FrameBuffer()
        result = buf.add(pkt.hex())
        assert len(result) == 1
        assert result[0] == pkt

    def test_hex_bytes_from_mqtt(self):
        """MQTT payloads are always bytes — a hex-encoded frame arrives as
        ASCII bytes like b"320B00..." rather than raw b"\\x32\\x0b..."."""
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        mqtt_payload = pkt.hex().encode("ascii")  # simulates MQTT delivering hex as bytes
        buf = FrameBuffer()
        result = buf.add(mqtt_payload)
        assert len(result) == 1
        assert result[0] == pkt

    def test_hex_string_with_spaces(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        hex_str = " ".join(f"{b:02x}" for b in pkt)
        buf = FrameBuffer()
        result = buf.add(hex_str)
        assert len(result) == 1

    def test_chunked_delivery(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        buf = FrameBuffer()
        # Deliver in two chunks
        mid = len(pkt) // 2
        result1 = buf.add(pkt[:mid])
        assert len(result1) == 0
        result2 = buf.add(pkt[mid:])
        assert len(result2) == 1
        assert result2[0] == pkt

    def test_garbage_before_packet(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        garbage = b"\xFF\xAA\xBB"
        buf = FrameBuffer()
        result = buf.add(garbage + pkt)
        assert len(result) == 1
        assert result[0] == pkt

    def test_two_packets_in_one_chunk(self):
        data1 = _make_data(pkt_num=1, messages=b"\x82\x04\x00\xE1")
        data2 = _make_data(pkt_num=2, messages=b"\x82\x04\x00\xE2")
        pkt1 = _build_packet(data1)
        pkt2 = _build_packet(data2)
        buf = FrameBuffer()
        result = buf.add(pkt1 + pkt2)
        assert len(result) == 2
        assert result[0] == pkt1
        assert result[1] == pkt2

    def test_invalid_hex_string(self):
        buf = FrameBuffer()
        result = buf.add("not-hex-data")
        assert result == []

    def test_odd_length_hex_string(self):
        buf = FrameBuffer()
        result = buf.add("ABC")
        assert result == []

    def test_empty_input(self):
        buf = FrameBuffer()
        assert buf.add(b"") == []
        assert buf.add("") == []

    def test_buffer_overflow_resets(self):
        buf = FrameBuffer(max_size=100)
        buf.add(b"\x00" * 101)
        # Buffer was reset, so a valid packet should still work
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = _build_packet(data)
        result = buf.add(pkt)
        assert len(result) == 1

    def test_invalid_etx_skips_to_next(self):
        """If ETX is wrong, buffer should skip and find the next valid packet."""
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        good_pkt = _build_packet(data)
        # Construct a bad packet with wrong ETX
        bad = bytearray(good_pkt)
        bad[-1] = 0xFF
        buf = FrameBuffer()
        # Bad packet first, then good packet
        result = buf.add(bytes(bad) + good_pkt)
        # Should find the good one (may skip bytes from bad one)
        assert any(p == good_pkt for p in result)

    def test_false_stx_in_data_does_not_stall(self):
        """A 0x32 byte in data with large size must not stall the buffer."""
        buf = FrameBuffer()
        # False STX followed by bytes that form a large size (> MAX_PACKET_LEN)
        false_stx_data = bytes([STX, 0x10, 0x00])  # size=4096, way over MAX_PACKET_LEN
        buf.add(false_stx_data)
        # Now add a real valid packet — it must be found
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        good_pkt = _build_packet(data)
        result = buf.add(good_pkt)
        assert len(result) == 1
        assert result[0] == good_pkt


# ── FrameParser tests ──


class TestFrameParser:
    def test_parse_single_variable_message(self):
        """Parse a packet with one Variable (2-byte) temperature message."""
        # Message 0x8204 (OutdoorAirTemperature), payload 0x00E1 = 22.5°C
        msg_bytes = b"\x82\x04\x00\xE1"
        data = _make_data(messages=msg_bytes)
        pkt = _build_packet(data)

        result = FrameParser.parse(pkt)
        assert result is not None
        assert result.crc_ok is True
        assert result.source == "100000"
        assert result.destination == "200000"
        assert result.packet_type == 1  # NORMAL
        assert result.data_type == 4  # NOTIFICATION
        assert result.packet_number == 1
        assert len(result.messages) == 1
        assert result.messages[0].message_id == 0x8204
        assert result.messages[0].raw_payload == b"\x00\xE1"

    def test_parse_enum_message(self):
        """Parse a packet with an Enum (1-byte) message."""
        # Message 0x8001 (OutdoorOperationStatus), payload 0x01
        # 0x8001 → bits 10-9 = (0x80 & 0x06) >> 1 = 0 → Enum (1 byte)
        msg_bytes = b"\x80\x01\x01"
        data = _make_data(messages=msg_bytes)
        pkt = _build_packet(data)

        result = FrameParser.parse(pkt)
        assert result is not None
        assert len(result.messages) == 1
        assert result.messages[0].message_id == 0x8001
        assert result.messages[0].raw_payload == b"\x01"

    def test_parse_long_variable_message(self):
        """Parse a packet with a LongVariable (4-byte) message."""
        # Message 0x8414 (OutdoorCumulativeEnergy) → bits 10-9 = 2 → LongVariable
        msg_bytes = b"\x84\x14\x00\x00\x03\xE8"
        data = _make_data(messages=msg_bytes)
        pkt = _build_packet(data)

        result = FrameParser.parse(pkt)
        assert result is not None
        assert len(result.messages) == 1
        assert result.messages[0].message_id == 0x8414
        assert result.messages[0].raw_payload == b"\x00\x00\x03\xE8"

    def test_parse_multiple_messages(self):
        """Parse a packet containing two messages."""
        # Msg 1: 0x8204 Variable temp, payload 0x00E1
        # Msg 2: 0x8001 Enum status, payload 0x01
        msg_bytes = b"\x82\x04\x00\xE1" + b"\x80\x01\x01"
        data = _make_data(capacity=2, messages=msg_bytes)
        pkt = _build_packet(data)

        result = FrameParser.parse(pkt)
        assert result is not None
        assert len(result.messages) == 2
        assert result.messages[0].message_id == 0x8204
        assert result.messages[1].message_id == 0x8001

    def test_crc_failure(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = bytearray(_build_packet(data))
        # Corrupt a CRC byte
        pkt[-2] ^= 0xFF
        result = FrameParser.parse(bytes(pkt))
        assert result is not None
        assert result.crc_ok is False
        # Still parses the messages
        assert len(result.messages) == 1

    def test_too_short_packet(self):
        assert FrameParser.parse(b"\x32\x00") is None

    def test_bad_stx(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = bytearray(_build_packet(data))
        pkt[0] = 0x00
        assert FrameParser.parse(bytes(pkt)) is None

    def test_bad_etx(self):
        data = _make_data(messages=b"\x82\x04\x00\xE1")
        pkt = bytearray(_build_packet(data))
        pkt[-1] = 0x00
        assert FrameParser.parse(bytes(pkt)) is None

    def test_addresses_extracted(self):
        data = _make_data(
            source=b"\x20\x01\x02",
            dest=b"\x10\x03\x04",
            messages=b"\x82\x04\x00\xE1",
        )
        pkt = _build_packet(data)
        result = FrameParser.parse(pkt)
        assert result is not None
        assert result.source == "200102"
        assert result.destination == "100304"

    def test_fixture_packet(self):
        """Test with a packet derived from the hex dump fixture format.

        Fixture line: 200000B0FFFFC014000142380129
        This is data only (no STX/Size/CRC/ETX).
        """
        data_hex = "200000B0FFFFC014000142380129"
        data = bytes.fromhex(data_hex)
        pkt = _build_packet(data)

        result = FrameParser.parse(pkt)
        assert result is not None
        assert result.source == "200000"
        assert result.destination == "b0ffff"
        assert result.packet_type == 1
        assert result.data_type == 4
        assert len(result.messages) == 1
        # 0x4238 = IndoorFlowTemperature, payload 0x0129 = 297 → 29.7°C
        assert result.messages[0].message_id == 0x4238
        assert result.messages[0].raw_payload == b"\x01\x29"
