"""Passively capture raw MQTT deliveries and inspect Samsung NASA frames."""

import argparse
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import TextIO

import paho.mqtt.client as mqtt

from samsungehs_gateway.frame_buffer import FrameBuffer
from samsungehs_gateway.frame_parser import FrameParser

DATA_TYPES = {
    0: "undefined", 1: "read", 2: "write", 3: "request",
    4: "notification", 5: "response", 6: "ack", 7: "nack",
}
DHW_TARGET = 0x4235


def inspect_frame(raw: bytes) -> dict:
    packet = FrameParser.parse(raw)
    if packet is None:
        return {"raw_hex": raw.hex(), "error": "invalid frame"}
    messages = []
    for msg in packet.messages:
        item = {"id": f"0x{msg.message_id:04X}", "payload": msg.raw_payload.hex()}
        if msg.message_id == DHW_TARGET and packet.crc_ok and packet.complete:
            item["temperature_c"] = int.from_bytes(msg.raw_payload, "big", signed=True) / 10
        messages.append(item)
    return {
        "raw_hex": raw.hex(), "source": packet.source, "destination": packet.destination,
        "info": raw[9], "packet_type": packet.packet_type, "data_type": packet.data_type,
        "operation": DATA_TYPES.get(packet.data_type, "unknown"),
        "packet_number": packet.packet_number, "capacity": raw[12],
        "crc_ok": packet.crc_ok, "complete": packet.complete, "messages": messages,
    }


class Capture:
    def __init__(self, output: TextIO, show_all: bool):
        self.output = output
        self.show_all = show_all
        self.buffer = FrameBuffer()
        self.counts = Counter()

    def record(self, payload: bytes, topic: str, retained: bool) -> None:
        timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        buffer = FrameBuffer() if retained else self.buffer
        frames = [inspect_frame(raw) for raw in buffer.add(payload)]
        # Preserve even fragmented, oversized or unparseable deliveries for offline analysis.
        self.output.write(json.dumps({
            "timestamp": timestamp, "topic": topic, "retained": retained,
            "payload_hex": payload.hex(), "frames": frames,
        }) + "\n")
        self.output.flush()
        self.counts["deliveries"] += 1
        for frame in frames:
            if "error" in frame:
                print(timestamp, frame["error"], flush=True)
                continue
            operation = frame["operation"]
            self.counts[operation] += 1
            target = any(m["id"] == "0x4235" for m in frame["messages"])
            valid = frame["crc_ok"] and frame["complete"]
            if not self.show_all and not target and valid and operation in ("notification", "response"):
                continue
            fields = []
            for msg in frame["messages"]:
                text = f"{msg['id']}={msg['payload']}"
                if "temperature_c" in msg:
                    text += f" ({msg['temperature_c']:.1f} C)"
                fields.append(text)
            print(
                timestamp, "**DHW**" if target else "-", "RETAINED" if retained else "live",
                f"{frame['source']} -> {frame['destination']}", f"#{frame['packet_number']}",
                f"{operation} ({frame['packet_type']}/{frame['data_type']})",
                "OK" if valid else "INVALID", *fields, flush=True,
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=os.getenv("MQTT_PORT", "1883"))
    parser.add_argument("--topic", default=os.getenv("MQTT_TOPIC_RAW", "/heatpump/raw"))
    parser.add_argument("--output", type=Path, help="New JSONL file (default: captures/<UTC time>.jsonl)")
    parser.add_argument("--all", action="store_true", help="Also display unrelated notifications and responses")
    args = parser.parse_args()
    if not args.topic or "+" in args.topic or "#" in args.topic:
        parser.error("Specify one exact raw MQTT topic, not a wildcard")

    path = args.output or Path("captures") / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ.jsonl")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5, reconnect_on_failure=False)
    if user := os.getenv("MQTT_USER"):
        client.username_pw_set(user, os.getenv("MQTT_PASSWORD", ""))

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            raise SystemExit(f"MQTT connection refused: {reason_code}")
        rc, _ = client.subscribe(args.topic)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            raise SystemExit(f"Cannot subscribe: {mqtt.error_string(rc)}")

    def on_subscribe(client, userdata, mid, reasons, properties):
        if not reasons or any(reason.is_failure for reason in reasons):
            raise SystemExit(f"Subscription refused: {reasons}")
        print(f"Listening on {args.topic} -> {path} (UTC, Ctrl+C to stop)", flush=True)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as output:
        capture = Capture(output, args.all)
        client.on_message = lambda client, userdata, msg: capture.record(msg.payload, msg.topic, msg.retain)
        client.connect(args.host, args.port)
        try:
            rc = client.loop_forever()
            raise SystemExit(f"Capture interrupted: {mqtt.error_string(rc)}")
        except KeyboardInterrupt:
            pass
        finally:
            client.disconnect()
            print(f"\nSaved {path}: {dict(capture.counts)}", file=sys.stderr)


if __name__ == "__main__":
    main()
