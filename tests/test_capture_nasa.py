import json
from io import StringIO

from tools.capture_nasa import Capture
from test_frame_parser import _build_packet, _make_data


def test_capture_preserves_fragmented_request_and_empty_ack(capsys):
    output = StringIO()
    capture = Capture(output, False)
    request = _build_packet(_make_data(
        pkt_data_type=0x13, messages=bytes.fromhex("4235 0230 4002 01"), capacity=2,
    ))
    ack = _build_packet(_make_data(pkt_data_type=0x16, capacity=0))
    capture.record(request[:8], "/heatpump/raw", False)
    capture.record(request[8:] + ack, "/heatpump/raw", False)
    first, second = map(json.loads, output.getvalue().splitlines())
    assert first["frames"] == []
    assert first["payload_hex"] + second["payload_hex"] == (request + ack).hex()
    command, reply = second["frames"]
    assert command["raw_hex"] == request.hex()
    assert command["operation"] == "request"
    assert command["messages"] == [
        {"id": "0x4235", "payload": "0230", "temperature_c": 56},
        {"id": "0x4002", "payload": "01"},
    ]
    assert reply["operation"] == "ack" and reply["messages"] == []
    text = capsys.readouterr().out
    assert "**DHW**" in text and "ack" in text


def test_capture_keeps_unrelated_and_invalid_frames(capsys):
    output = StringIO()
    capture = Capture(output, False)
    ordinary = _build_packet(_make_data(messages=bytes.fromhex("8204 00ab")))
    bad = bytearray(_build_packet(_make_data(messages=bytes.fromhex("4235 0226"))))
    bad[-2] ^= 1
    capture.record((ordinary + bad).hex().encode(), "/heatpump/raw", True)
    entry = json.loads(output.getvalue())
    assert entry["retained"]
    notification, invalid = entry["frames"]
    assert notification["raw_hex"] == ordinary.hex()
    assert not invalid["crc_ok"] and invalid["raw_hex"] == bad.hex()
    assert "temperature_c" not in invalid["messages"][0]
    text = capsys.readouterr().out
    assert "0x8204" not in text and "INVALID" in text and "RETAINED" in text
