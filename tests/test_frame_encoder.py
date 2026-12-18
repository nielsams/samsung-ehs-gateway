"""Offline regression vectors from the SmartThings and wired-controller captures."""

import json

import pytest

from samsungehs_gateway.frame_encoder import encode_dhw_target, verify_captured_request
from samsungehs_gateway.frame_parser import FrameParser, NasaMessage
from tools.verify_nasa import verify_capture
from test_frame_parser import _build_packet, _make_data


# Each row: target, request, ACK, first and second indoor notifications.
EXCHANGES = [
    (56, "32001262006d200000c013640142350230a6f134", "32000e20000062006dc016640057db34",
     "320012200000b300ffc0142f014235023045c334", "320012200000b300ffc014310142350230dfe434"),
    (57, "32001262006d200000c01366014235023a8cfb34", "32000e20000062006dc016660031b934",
     "320012200000b300ffc01437014235023af34f34", "320012200000b300ffc0143a014235023abd0c34"),
    (56, "32001262006d200000c013680142350230ad1234", "32000e20000062006dc016680012b634",
     "320012200000b300ffc0143d0142350230d40734", "320012200000b300ffc0143f01423502305f4734"),
    (55, "32001262006d200000c0136a014235022654a534", "32000e20000062006dc0166a0074d434",
     "320012200000b300ffc01443014235022663cf34", "320012200000b300ffc014450142350226ee2e34"),
]
WIRED_REPORT = "320018200000b300ffc014ae034065014066014235022b45c734"


@pytest.mark.parametrize("temperature,request_hex,ack_hex,first,second", EXCHANGES)
def test_captured_exchange(temperature, request_hex, ack_hex, first, second):
    raw = bytes.fromhex(request_hex)
    verify_captured_request(raw)
    request = FrameParser.parse(raw)
    preview = encode_dhw_target(temperature, request.packet_number)
    assert preview[:3] == raw[:3] and preview[6:-3] == raw[6:-3]
    assert preview[3:6] == bytes.fromhex("8000ff")
    assert FrameParser.parse(preview).crc_ok
    ack = FrameParser.parse(bytes.fromhex(ack_hex))
    assert ack.crc_ok and ack.complete and ack.data_type == 6 and not ack.messages
    assert (ack.source, ack.destination, ack.packet_number) == (
        request.destination, request.source, request.packet_number,
    )
    for report in (first, second):
        packet = FrameParser.parse(bytes.fromhex(report))
        assert packet.crc_ok and packet.complete and packet.data_type == 4
        assert packet.source == request.destination and packet.messages == request.messages


@pytest.mark.parametrize("number", [0, 255])
def test_half_degree_preview_matches_wired_value_only(number):
    report = FrameParser.parse(bytes.fromhex(WIRED_REPORT))
    packet = FrameParser.parse(encode_dhw_target(55.5, number))
    assert packet.crc_ok and packet.complete and packet.packet_number == number
    assert packet.messages == (report.messages[2],) == (NasaMessage(0x4235, b"\x02\x2b"),)


@pytest.mark.parametrize("value,number", [
    (29.5, 0), (70.5, 0), (55.25, 0), ("55", 0), (True, 0), (float("nan"), 0),
    (55, -1), (55, 256), (55, True), (55, 1.5),
])
def test_reject_invalid_preview(value, number):
    with pytest.raises(ValueError):
        encode_dhw_target(value, number)


def test_capture_comparison_rejects_wrong_shape_crc_and_header():
    raw = bytes.fromhex(EXCHANGES[0][1])
    for invalid in (
        bytes.fromhex(WIRED_REPORT), raw[:-3] + b"\0\0\x34",
        _build_packet(raw[3:9] + b"\xc8" + raw[10:-3]),
        _build_packet(_make_data(pkt_data_type=0x13, capacity=2, messages=bytes.fromhex("4235 0230 4065 01"))),
    ):
        with pytest.raises(ValueError):
            verify_captured_request(invalid)


def test_verify_uses_raw_fragments_and_detects_service_tool(tmp_path):
    path = tmp_path / "capture.jsonl"
    request = EXCHANGES[0][1]
    service = encode_dhw_target(54, 100).hex()
    with path.open("w") as output:
        for chunk, retained in [(service, True), (request[:16], False), (request[16:] + WIRED_REPORT, False)]:
            print(json.dumps({"retained": retained, "payload_hex": chunk}), file=output)
    assert verify_capture(path) == (1, 1)
    with path.open("a") as output:
        print(json.dumps({"retained": False, "payload_hex": service}), file=output)
    with pytest.raises(ValueError, match="Service tool"):
        verify_capture(path)
