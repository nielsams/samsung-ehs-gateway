"""Tests for FrameDecoder."""

from __future__ import annotations

import binascii
import struct

import pytest

from samsungehs_gateway.frame_decoder import (
    FrameDecoder, MESSAGE_REGISTRY, _decode_value, _detect_frame_type,
    MessageDef, _ERROR_CODE_NONE,
)
from samsungehs_gateway.frame_parser import ParsedPacket, NasaMessage


def _make_parsed_packet(
    messages: list[tuple[int, bytes]],
    source: str = "100000",
    destination: str = "200000",
    packet_type: int = 1,
    data_type: int = 4,
    crc_ok: bool = True,
    raw_length: int = 100,
) -> ParsedPacket:
    return ParsedPacket(
        source=source,
        destination=destination,
        packet_type=packet_type,
        data_type=data_type,
        packet_number=1,
        messages=tuple(NasaMessage(msg_id, payload) for msg_id, payload in messages),
        crc_ok=crc_ok,
        raw_length=raw_length,
    )


# ── Temperature decoding ──


class TestTemperatureDecoding:
    def test_positive_temperature(self):
        """22.5°C = 225 = 0x00E1."""
        d = MessageDef("test_temp", "temp")
        assert _decode_value(d, b"\x00\xE1") == 22.5

    def test_negative_temperature(self):
        """-5.0°C = -50 signed 16-bit BE."""
        d = MessageDef("test_temp", "temp")
        payload = struct.pack(">h", -50)
        assert _decode_value(d, payload) == -5.0

    def test_zero_temperature(self):
        d = MessageDef("test_temp", "temp")
        assert _decode_value(d, b"\x00\x00") == 0.0

    def test_fixture_temperature(self):
        """From fixture: 0x4238 payload 0x0129 = 297 → 29.7°C."""
        d = MESSAGE_REGISTRY[0x4238]
        assert _decode_value(d, b"\x01\x29") == 29.7


# ── Integer decoding ──


class TestIntegerDecoding:
    def test_2byte_integer(self):
        """Compressor frequency as 2-byte unsigned."""
        d = MESSAGE_REGISTRY[0x8238]  # compressor_frequency
        assert _decode_value(d, b"\x00\x3C") == 60

    def test_eev_position(self):
        d = MESSAGE_REGISTRY[0x8229]  # eev_position
        assert _decode_value(d, b"\x07\xD0") == 2000

    def test_1byte_integer(self):
        """Water pump speed as 1-byte."""
        d = MESSAGE_REGISTRY[0x40C4]  # water_pump_speed
        assert _decode_value(d, b"\x64") == 100


# ── Power/energy decoding ──


class TestPowerEnergyDecoding:
    def test_power_2byte(self):
        """Raw value is watts: 5500 W as signed 16-bit."""
        d = MESSAGE_REGISTRY[0x8413]  # power_usage
        payload = struct.pack(">h", 5500)
        assert _decode_value(d, payload) == 5500

    def test_power_4byte(self):
        d = MESSAGE_REGISTRY[0x8413]
        payload = struct.pack(">l", 835)
        assert _decode_value(d, payload) == 835

    def test_energy_4byte(self):
        """Raw value is Wh: 9,240,802 Wh as signed 32-bit."""
        d = MESSAGE_REGISTRY[0x8414]  # energy_consumption
        payload = struct.pack(">l", 9240802)
        assert _decode_value(d, payload) == 9240802

    def test_generation_power_and_energy(self):
        assert _decode_value(MESSAGE_REGISTRY[0x4426], struct.pack(">l", 4844)) == 4844
        assert _decode_value(MESSAGE_REGISTRY[0x4427], struct.pack(">l", 29365230)) == 29365230

    def test_zero_power(self):
        d = MESSAGE_REGISTRY[0x8413]
        assert _decode_value(d, b"\x00\x00") == 0.0


# ── Float decoding ──


class TestFloatDecoding:
    def test_flow_rate(self):
        """5.4 L/min = 54 as unsigned 16-bit * 0.1."""
        d = MESSAGE_REGISTRY[0x42E9]  # flow_rate
        payload = struct.pack(">H", 54)
        assert _decode_value(d, payload) == 5.4

    def test_dhw_time(self):
        """30.0 minutes = 300 as signed 16-bit * 0.1."""
        d = MESSAGE_REGISTRY[0x4263]  # dhw_min_operating_time
        payload = struct.pack(">h", 300)
        assert _decode_value(d, payload) == 30.0


# ── String decoding ──


class TestStringDecoding:
    def test_error_code(self):
        d = MESSAGE_REGISTRY[0x0202]  # error_code
        result = _decode_value(d, b"\x00\x00")
        assert result == "0000"

    def test_empty_payload(self):
        d = MessageDef("test", "str")
        assert _decode_value(d, b"") is None


# ── FrameDecoder integration ──


class TestFrameDecoder:
    def test_decode_notification_packet(self):
        """Decode a NORMAL/NOTIFICATION packet with a temperature message."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")])
        result = decoder.decode(pkt)
        assert result is not None
        assert result["version"] == 1.1
        assert result["source"] == "outdoor_unit"
        assert result["payload"]["outdoor_temperature"] == 22.5
        assert "timestamp" in result
        assert "frame_type" in result

    def test_decode_response_packet(self):
        """RESPONSE data type should also be decoded."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")], data_type=5)
        result = decoder.decode(pkt)
        assert result is not None
        assert result["payload"]["outdoor_temperature"] == 22.5

    def test_ignore_non_normal_packet_type(self):
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")], packet_type=0)
        assert decoder.decode(pkt) is None

    def test_ignore_read_data_type(self):
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")], data_type=1)
        assert decoder.decode(pkt) is None

    def test_heartbeat_dropped(self):
        """Packets shorter than 25 bytes (heartbeat) are dropped immediately."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")], raw_length=20)
        assert decoder.decode(pkt) is None

    def test_unknown_message_ids_skipped(self):
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0xFFFF, b"\x00")])
        assert decoder.decode(pkt) is None

    def test_state_merging(self):
        """Multiple packets should merge into accumulated state."""
        decoder = FrameDecoder()

        pkt1 = _make_parsed_packet([(0x8204, b"\x00\xE1")])  # outdoor_temp = 22.5
        result1 = decoder.decode(pkt1)
        assert result1 is not None
        assert "outdoor_temperature" in result1["payload"]

        pkt2 = _make_parsed_packet([(0x8238, b"\x00\x3C")])  # compressor_freq = 60
        result2 = decoder.decode(pkt2)
        assert result2 is not None
        # Both values should be present
        assert result2["payload"]["outdoor_temperature"] == 22.5
        assert result2["payload"]["compressor_frequency"] == 60

    def test_state_updates_value(self):
        """New value for same sensor should update state."""
        decoder = FrameDecoder()

        pkt1 = _make_parsed_packet([(0x8204, b"\x00\xE1")])  # 22.5
        decoder.decode(pkt1)

        pkt2 = _make_parsed_packet([(0x8204, b"\x01\x00")])  # 25.6
        result = decoder.decode(pkt2)
        assert result is not None
        assert result["payload"]["outdoor_temperature"] == 25.6

    def test_multiple_messages_in_one_packet(self):
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([
            (0x8204, b"\x00\xE1"),  # outdoor_temperature = 22.5
            (0x8238, b"\x00\x3C"),  # compressor_frequency = 60
        ])
        result = decoder.decode(pkt)
        assert result is not None
        assert result["payload"]["outdoor_temperature"] == 22.5
        assert result["payload"]["compressor_frequency"] == 60

    def test_per_device_state(self):
        """Different source addresses maintain separate state."""
        decoder = FrameDecoder()

        pkt1 = _make_parsed_packet([(0x8204, b"\x00\xE1")], source="100000")
        decoder.decode(pkt1)

        pkt2 = _make_parsed_packet([(0x4238, b"\x01\x29")], source="200000")
        result = decoder.decode(pkt2)
        assert result is not None
        # Only indoor sensor for source indoor_unit
        assert "outdoor_temperature" not in result["payload"]
        assert result["payload"]["leaving_water_temperature"] == 29.7

        # Outdoor state still intact
        state = decoder.get_state("outdoor_unit")
        assert state["outdoor_temperature"] == 22.5

    def test_crc_failure_dropped(self):
        """Packets with CRC failure are dropped."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8204, b"\x00\xE1")], crc_ok=False)
        assert decoder.decode(pkt) is None

    def test_fixture_derived_packet(self):
        """Test with data from fixture: 200000B0FFFFC01400010142380129.

        Message 0x4238 (leaving_water_temperature), payload 0x0129 = 29.7°C.
        """
        decoder = FrameDecoder()
        pkt = _make_parsed_packet(
            [(0x4238, b"\x01\x29")],
            source="200000",
            destination="b0ffff",
        )
        result = decoder.decode(pkt)
        assert result is not None
        assert result["payload"]["leaving_water_temperature"] == 29.7


# ── Frame type detection ──


class TestFrameTypeDetection:
    def test_heartbeat_short_packet(self):
        assert _detect_frame_type(20, set(), {}) == "heartbeat"

    def test_mode_medium_packet(self):
        assert _detect_frame_type(30, set(), {}) == "mode"

    def test_energy_packet(self):
        assert _detect_frame_type(45, set(), {}) == "energy"

    def test_main_with_compressor_freq(self):
        assert _detect_frame_type(60, {0x8238}, {}) == "main"

    def test_dhw_with_timer(self):
        assert _detect_frame_type(60, {0x4263}, {}) == "dhw"

    def test_main_fallback_large_packet(self):
        assert _detect_frame_type(70, {0x8204}, {}) == "main"

    def test_error_overrides_length(self):
        """A real error_code takes precedence over length-based classification."""
        assert _detect_frame_type(60, set(), {"error_code": "0042"}) == "error"

    def test_no_error_when_ffff(self):
        """error_code ffff (no error) should not classify as error."""
        assert _detect_frame_type(60, set(), {"error_code": "ffff"}) == "main"

    def test_frame_type_in_decoder_output(self):
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([(0x8238, b"\x00\x3C")], raw_length=60)
        result = decoder.decode(pkt)
        assert result["frame_type"] == "main"


# ── Error code filtering ──


class TestErrorCodeFiltering:
    def test_ffff_omitted_from_payload(self):
        """error_code 'ffff' should not appear in payload."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([
            (0x8204, b"\x00\xE1"),
            (0x0202, b"\xff\xff"),
        ])
        result = decoder.decode(pkt)
        assert result is not None
        assert "error_code" not in result["payload"]

    def test_real_error_kept_in_payload(self):
        """A non-ffff error_code must remain in payload."""
        decoder = FrameDecoder()
        pkt = _make_parsed_packet([
            (0x8204, b"\x00\xE1"),
            (0x0202, b"\x00\x42"),
        ])
        result = decoder.decode(pkt)
        assert result is not None
        assert result["payload"]["error_code"] == "0042"
        assert result["frame_type"] == "error"

    def test_ffff_cleared_from_state(self):
        """After receiving ffff, error_code should be cleared from merged state."""
        decoder = FrameDecoder()
        # First: real error
        pkt1 = _make_parsed_packet([(0x0202, b"\x00\x42")])
        r1 = decoder.decode(pkt1)
        assert r1["payload"]["error_code"] == "0042"
        # Then: no error
        pkt2 = _make_parsed_packet([(0x0202, b"\xff\xff"), (0x8204, b"\x00\xE1")])
        r2 = decoder.decode(pkt2)
        assert "error_code" not in r2["payload"]
