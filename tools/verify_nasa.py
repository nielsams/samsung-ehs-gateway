"""Verify DHW request encoding against local NASA captures, without connecting to MQTT."""

import argparse
import json
from pathlib import Path

from samsungehs_gateway.commands import INDOOR, TARGET
from samsungehs_gateway.frame_buffer import FrameBuffer
from samsungehs_gateway.frame_encoder import encode_dhw_target, verify_captured_request
from samsungehs_gateway.frame_parser import FrameParser


def verify_capture(path: Path) -> tuple[int, int]:
    """Reassemble original deliveries rather than trusting pre-decoded JSON fields."""
    buffer = FrameBuffer()
    indoor_sources = set()
    requests = 0
    targets = 0
    with path.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            record = json.loads(line)
            if record["retained"]:
                continue
            for raw in buffer.add(bytes.fromhex(record["payload_hex"])):
                packet = FrameParser.parse(raw)
                if packet is None or not packet.crc_ok or not packet.complete:
                    raise ValueError(f"Invalid frame at line {number}")
                if packet.source.startswith("80"):
                    raise ValueError(f"Service tool source {packet.source} observed at line {number}")
                if packet.source.startswith("20"):
                    indoor_sources.add(packet.source)
                if not any(msg.message_id == TARGET for msg in packet.messages):
                    continue
                if packet.data_type == 3:
                    verify_captured_request(raw)
                    requests += 1
                elif packet.source == INDOOR and packet.data_type == 4 and packet.packet_type == 1:
                    targets += 1
    if indoor_sources != {INDOOR} or not targets:
        raise ValueError("Expected a single indoor unit 200000 reporting the DHW target")
    return requests, targets


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("captures", type=Path, nargs="+")
    parser.add_argument("--temperature", type=float)
    parser.add_argument("--packet-number", type=int)
    args = parser.parse_args()
    if (args.temperature is None) != (args.packet_number is None):
        parser.error("Specify both --temperature and --packet-number for a preview")
    matched = 0
    for path in args.captures:
        try:
            requests, reports = verify_capture(path)
        except (OSError, KeyError, TypeError, ValueError) as exc:
            parser.error(f"{path}: {exc}")
        matched += requests
        print(f"{path}: {requests} byte-identical DHW requests, {reports} indoor target notifications")
    if not matched:
        parser.error("No DHW requests found; notifications alone cannot verify the encoder")
    if args.temperature is not None:
        try:
            preview = encode_dhw_target(args.temperature, args.packet_number)
        except ValueError as exc:
            parser.error(str(exc))
        print(f"Offline JIG preview (not transmitted): {preview.hex(' ')}")


if __name__ == "__main__":
    main()
