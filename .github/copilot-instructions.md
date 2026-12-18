# Copilot Instructions

## Project Overview

Lightweight, standalone Python service that decodes Samsung EHS heat pump RS485 frames from MQTT and republishes them as structured JSON. Runs as a container — no Home Assistant dependency at runtime.

All code lives in the `samsungehs_gateway/` package.

## Build, Test, Run

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests/ -v             # run all tests
python -m pytest tests/test_frame_parser.py::TestFrameParser::test_parse_single_variable_message  # single test
python -m samsungehs_gateway           # needs MQTT broker and api.htpasswd
docker build -t samsung-ehs-gateway .   # build container
```

## Architecture

```
MQTT (heatpump/raw) → FrameBuffer → FrameParser → FrameDecoder → MQTT (heatpump/decoded)
```

The parser also feeds `RegisterStore` (SQLite) before MQTT throttling. `api.py` exposes authenticated FastAPI views and allowlisted DHW requests. Simulated mode must never publish commands. Live requests must pass the same safeguards and must never update observed registers or replay persisted commands.

| Class | File | Role |
|---|---|---|
| `FrameBuffer` | `frame_buffer.py` | Accumulates raw bytes (binary or hex-string), finds STX `0x32`, extracts complete packets by size field |
| `FrameParser` | `frame_parser.py` | Validates STX/ETX/CRC-16, extracts header (addresses, type, capacity) and message list |
| `FrameDecoder` | `frame_decoder.py` | Maps NASA message IDs to named sensor fields, converts values, merges per-device state |
| `MQTTClient` | `mqtt_client.py` | paho-mqtt v5 subscribe/publish and auto-reconnect |

### NASA Protocol Summary

- **Packet**: `STX(0x32)` + `Size(2B BE)` + `Data...` + `CRC16(2B BE)` + `ETX(0x34)`
- **CRC**: `binascii.crc_hqx(data, 0)` over bytes between size and CRC fields
- **Data layout**: `src(3B)` + `dst(3B)` + `info(1B)` + `type(1B)` + `pkt_num(1B)` + `capacity(1B)` + `messages...`
- **Message**: `msg_id(2B BE)` + payload; size derived from msg_id bits 10-9: Enum(1B), Variable(2B), LongVariable(4B), Structure(rest)
- **Temperatures**: signed 16-bit BE × 0.1 → °C
- **Power**: signed BE × 0.1 → kW (2 or 4 bytes)
- **Integers**: unsigned big-endian (fan RPM, Hz, EEV steps)

### MQTT

- Subscribe: `heatpump/raw` (configurable via `MQTT_TOPIC_RAW`)
- Publish: `heatpump/decoded` (configurable via `MQTT_TOPIC_DECODED`)
- MQTT v5, `message_expiry_interval=3600`, `retain=True`
- Auto-reconnect on disconnect
- All settings via env vars: `MQTT_HOST`, `MQTT_PORT`, `MQTT_USER`, `MQTT_PASSWORD`, `MQTT_TOPIC_RAW`, `MQTT_TOPIC_DECODED`, `BROADCAST_INTERVAL`, `DECODED_MESSAGE_EXPIRY`, `LOG_LEVEL`

### Output Format

The decoder merges messages per source device and publishes the accumulated state:

```json
{
  "version": 1.1,
  "source": "outdoor_unit",
  "destination": "broadcast",
  "frame_type": "main",
  "timestamp": "2026-04-20T17:12:00.123Z",
  "raw_length": 64,
  "payload": {
    "outdoor_temperature": 11.8,
    "leaving_water_temperature": 25.2,
    "return_water_temperature": 25.2,
    "flow_rate": 5.4,
    "flow_set_point_temperature": 35.0,
    "water_law_target_temperature": 35.0,
    "compressor_frequency": 0,
    "target_compressor_frequency": 0,
    "power_usage": 30,
    "energy_consumption": 1200,
    "power_generation": 0.0,
    "energy_generation": 0.0,
    "fan_1_speed": 0,
    "fan_2_speed": 0,
    "eev_position": 2000,
    "eva_out_temperature": 10.5,
    "eva_in_temperature": 11.0,
    "condenser_out_temperature": 25.0,
    "condenser_in_temperature": 24.5,
    "suction_temperature": 10.0,
    "discharge_target_temperature": 50.0,
    "tw1_temperature": 25.0,
    "tw2_temperature": 25.0,
    "water_pump_speed": 50
  }
}
```

## Conventions

- Keep runtime dependencies small. Configuration uses environment variables and a mounted bcrypt htpasswd file.
- Put API-only register definitions in `registers.py` so they do not change the MQTT v1.1 payload.
- New sensors: add a `MessageDef` entry to `MESSAGE_REGISTRY` in `frame_decoder.py` with the hex message ID, field name, and decode type.
- Tests use pytest. Test helpers `_build_packet()` and `_make_data()` construct valid NASA packets for test input.
- Must run continuously without memory leaks.
- Log invalid frames, CRC errors, and unknown message IDs at DEBUG level.
