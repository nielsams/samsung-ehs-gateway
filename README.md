# Samsung EHS Gateway

Standalone Samsung EHS gateway with authenticated telemetry and simulated or live DHW requests. It preserves the decoder's retained MQTT JSON output. No Home Assistant, Samsung cloud or active polling.

## How It Works

```
MQTT (raw topic) → FrameBuffer → FrameParser → FrameDecoder → MQTT (decoded topic)
                                       └────→ SQLite → GET /v1/...
```

The service subscribes to an MQTT topic carrying raw NASA protocol frames (binary or hex-encoded) from a Samsung EHS heat pump's RS485 bus. It reassembles, validates, and decodes the frames into human-readable JSON, then publishes the result on a separate MQTT topic.

## Quick Start

```bash
# From the repository root, create a bcrypt password file (prompts for password).
umask 077
mkdir -p gateway-data
htpasswd -Bc -C 12 gateway-data/api.htpasswd reader
# Set broker credentials and topics in docker-compose.yml as needed.
MQTT_HOST=your-broker-hostname docker compose up -d --build
curl -u reader http://127.0.0.1:8000/v1/status
```

Use `htpasswd -B -C 12 gateway-data/api.htpasswd another-user` without `-c` to add or update users.
Use nonempty ASCII credentials (password up to 72 bytes). Compose mounts `./gateway-data` at `/data`; restart the gateway after changing the password file. A missing, empty or malformed file prevents startup. Basic authentication does not encrypt credentials. Compose publishes only on loopback; use HTTPS through a trusted reverse proxy for remote access.

When migrating, stop the old decoder before starting the gateway to avoid duplicate publishers. Copy your existing broker and topic settings exactly, including any leading `/`. Use one gateway per database. `./gateway-data/registers.sqlite3` persists across container replacements.

## Reading the API

| GET path | Observations |
|---|---|
| `/v1/status` | All recognized registers, separated by source address |
| `/v1/dhw` | Tank and target temperatures, power, mode and DHW settings |
| `/v1/dhw/target` | Target temperature (`0x4235`) |
| `/v1/dhw/mode` | Mode (`0x4066`: 0 Eco, 1 Standard, 2 Power, 3 Force) |
| `/v1/heating` | Indoor mode, water temperatures, flow, pump speed, offset and outdoor temperature |
| `/v1/heating/offset` | Signed water-law adjustment (`0x4248`), still called `water_law_target_temperature` on MQTT |
| `/v1/commands/{id}` | Your recorded command result, or 404 if absent or owned by another account |

All endpoints require HTTP Basic authentication (401 otherwise). Reads never request data from the equipment. A partial group contains only observed registers. If none match, the response is **404**, e.g. `{"detail":"No telemetry observed for DHW target temperature"}`. A database read failure returns 503.

Example `/v1/dhw/target` response:

```json
{
  "registers": [{
    "source": "indoor_unit", "address": "200000", "message_id": "0x4235",
    "name": "dhw_target_temperature", "value": 55.0, "previous_value": 50.0,
    "unit": "°C", "quality": "good",
    "last_seen": "2026-12-18T12:49:20+00:00",
    "last_changed": "2026-12-18T12:30:00+00:00"
  }]
}
```

SQLite stores the latest value and previous **distinct** value (omitted until a change) per source address and message ID. Only complete, CRC-valid, live notifications and responses update the store, including short single-register responses. Repeated observations refresh `last_seen`, not `last_changed`. `good` means recently observed, not verified safe for control. After restart or timeout, last-known readings remain visible as `stale` until individually observed again. Do not treat them as current. Retained MQTT replays do not confirm freshness. The store never seeds MQTT output.

Additional register mappings follow [EHS Sentinel's NASA repository](https://github.com/echoDaveD/ehs_sentinel_hacs_integration/blob/762286c406238d6f93a0e4cfb9c06458981a9fbc/custom_components/ehs_sentinel/data/nasa_repository.yml). They are API-only; availability depends on equipment and bus traffic.

## DHW target changes

`PUT /v1/dhw/target` defaults to `simulated`, which validates and logs without sending a heat pump command.
Only `live` invokes the encoder and publishes to `MQTT_TOPIC_COMMAND`. Set `WRITE_MODE`
in `docker-compose.yml` and recreate the container after changes. To prevent PUT requests
entirely, leave `WRITABLE_ENDPOINTS` or `WRITE_USERS` empty.
PUT never updates observed registers. All other resources reject PUT (405).

Add a dedicated account to the existing password file (do not use `-c`) and include
its username in `WRITE_USERS` in Compose:

```bash
htpasswd -B -C 12 gateway-data/api.htpasswd automation
docker compose up -d --build
curl -u automation http://127.0.0.1:8000/v1/dhw/target

# Example only if indoor unit 200000 currently reports 55 °C:
curl -u automation -X PUT http://127.0.0.1:8000/v1/dhw/target \
  -H 'Content-Type: application/json' \
  -d '{"temperature":54,"expected_temperature":55}'
curl -u automation http://127.0.0.1:8000/v1/commands/REPLACE_WITH_COMMAND_ID
```

| Setting | Policy |
|---|---|
| `WRITE_MODE` | `simulated` (default) or `live`. Any other value fails startup. |
| `WRITABLE_ENDPOINTS` | Exact comma-separated allowlist. Empty by default; Compose lists only `dhw/target`. No wildcards. |
| `WRITE_USERS` | Comma-separated authenticated usernames; empty by default. |
| `DHW_TARGET_MIN`, `DHW_TARGET_MAX` | Inclusive limits in whole °C, default 45–55. The outer 30–70 range is a simulation constraint from Sentinel, not a verified safe range for your installation. |
| `DHW_TARGET_MAX_CHANGE` | Maximum difference from observed target (default 5 °C). |
| `WRITE_STATE_MAX_AGE` | Require a confirmed target younger than 60 seconds by default, never exceeding the normal freshness window. |
| `WRITE_COOLDOWN` | Minimum seconds between change attempts across users, including simulations and uncertain publishes (default 60). |

Both JSON fields accept numbers in 0.5 °C increments (for example, `{"temperature":54.5,"expected_temperature":55}`). Values are never rounded to a permitted step. Each authorized, well-formed request is evaluated against current observations and receives a new `command_id`, including retries and policy rejections. Repeating an accepted change during cooldown returns 429. Use `GET /v1/commands/{id}` to retrieve a previous result without making another attempt.

HTTP 200 means `simulated` or `no_change`, with `transmitted: false`. Authorized, well-formed attempts, including policy rejections, are stored in SQLite. No-change requests never send a command or consume cooldown.

In both modes, the gateway publishes each recorded status change to `/heatpump/command-status`
as non-retained QoS 1 JSON matching `GET /v1/commands/{command_id}`. Live sends emit
`publishing` followed by `published`, `unknown` or `rejected`. Interrupted sends are
reported as `unknown` on reconnect after restart. Requests rejected before a command ID
is assigned produce no event. Grant the gateway publish access and restrict subscribers
to trusted readers. Events may be duplicated or missed; use the API for the stored
result. Status delivery failures never trigger a heat pump command retry.

On upgrade, historical `dry_run` and `test_published` statuses become `simulated` and
`published`. Command IDs, timestamps, packet numbers and cooldowns are preserved.

Failures: 403 disabled or unauthorized; 409 missing, ambiguous, stale, unconfirmed or mismatched target; 422 invalid input or limits; 429 cooldown; 503 MQTT disconnected or SQLite unavailable. The target must come from indoor unit `200000` alone. `GET /v1/commands/{id}` retrieves the original record, not a new validation.

### Isolated MQTT transport test

**Keep the PUSR and all hardware bridges unsubscribed from the test topic, including
wildcard subscriptions.** The payload is a real binary NASA frame, not a JSON simulation.
The gateway cannot determine what is subscribed. Do not connect this mode to equipment.

Run the end-to-end suite first (requires `mosquitto` on PATH and the development dependencies).
It starts a temporary broker and gateway on loopback, uses synthetic telemetry and a private
SQLite database, and prints the captured frame. It never uses the Compose broker.

```bash
env -u GATEWAY_TEST_USER python -m pytest -q -s tests/test_command_http.py
```

To check a running API on `127.0.0.1:8000`, wait for a fresh in-policy target and supply
an allowlisted user. This suite prompts for the password and sends only invalid or
no-change requests. It does not require MQTT credentials.

```bash
GATEWAY_TEST_USER=automation python -m pytest -q -s tests/test_command_http.py -k local_api
```

For a separate broker test, use `live` with an isolated command topic and an independent
subscriber. The supplied topic remains `/heatpump/command-test`. Restore `simulated`
and recreate the container when finished. Live mode blocks publishing after a disconnect until fresh indoor
target telemetry arrives, or after JIG-class traffic until restart.

An accepted change publishes one non-retained MQTT v5 QoS 0 frame with a five-second
expiry. HTTP 202 `published` means Paho completed a local send, **not** that a
subscriber received it or the heat pump accepted it. Check the subscriber independently.
The result includes `packet_number`, `published_at` and `equipment_confirmed: false`.
Only one publish may be in flight. Timeout or interruption leaves `unknown` with
`transmitted: null`; the gateway never retries or replays it. Check command history
before any further action. Equipment acknowledgement and read-back are not implemented.

## Configuration

Environment defaults for a local process (Compose overrides some values):

| Variable | Default | Description |
|---|---|---|
| `MQTT_HOST` | `localhost` | MQTT broker hostname or IP |
| `MQTT_PORT` | `1883` | MQTT broker port |
| `MQTT_USER` | *(empty)* | MQTT username (omit if no auth) |
| `MQTT_PASSWORD` | *(empty)* | MQTT password |
| `MQTT_TOPIC_RAW` | `heatpump/raw` | Topic to subscribe for raw frames |
| `MQTT_TOPIC_DECODED` | `heatpump/decoded` | Topic to publish decoded JSON |
| `MQTT_TOPIC_COMMAND` | *(unset)* | Required in `live`: exact publish topic, distinct from the raw subscription and decoded topic |
| `MQTT_TOPIC_COMMAND_STATUS` | `/heatpump/command-status` | Exact status topic, separate from raw, decoded and command topics |
| `BROADCAST_INTERVAL` | `10` | Seconds between publishes per source/frame_type (0 = immediate) |
| `DECODED_MESSAGE_EXPIRY` | `3600` | TTL in seconds for decoded MQTT messages |
| `LOG_LEVEL` | `INFO` | Log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `API_HOST` | `127.0.0.1` | Listen address (`0.0.0.0` inside Compose) |
| `API_PORT` | `8000` | HTTP listen port |
| `API_PASSWORD_FILE` | `api.htpasswd` | bcrypt htpasswd path |
| `STATE_DB` | `registers.sqlite3` | SQLite path in a writable directory |
| `STATE_STALE_SECONDS` | `300` | Positive register freshness interval in seconds |

## Output Format

Each decoded message is published as a retained MQTT message with the following structure:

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
    "compressor_frequency": 0,
    "target_compressor_frequency": 0,
    "power_usage": 27,
    "energy_consumption": 7156624,
    "fan_1_speed": 0,
    "eev_position": 2000,
    "condenser_out_temperature": 12.7,
    "tw1_temperature": 24.7,
    "tw2_temperature": 24.7
  }
}
```

### Frame Types

| Type | Description |
|---|---|
| `main` | Primary sensor data (temperatures, compressor, fans) |
| `mode` | Operating mode updates |
| `energy` | Energy/power readings |
| `dhw` | Domestic hot water data |
| `error` | Error condition (includes `error_code` in payload) |

Indoor payloads include `dhw_target_temperature` (setpoint, `0x4235`) and
`dhw_tank_temperature` (measured tank temperature, `0x4237`) in °C once observed.
Short DHW temperature reports are published as `dhw` frames. Heartbeats are dropped.

### Known Devices

| Address | Name |
|---|---|
| `100000` | `outdoor_unit` |
| `200000` | `indoor_unit` |
| `b000ff` | `broadcast` |
| `b300ff` | `thermostat` |

Unknown addresses fall back to their raw hex representation.

## Decoded Fields

| Field | Unit | Source |
|---|---|---|
| `outdoor_temperature` | °C | Outdoor unit |
| `condenser_in_temperature` | °C | Outdoor unit |
| `condenser_out_temperature` | °C | Outdoor unit |
| `eva_in_temperature` | °C | Outdoor unit |
| `eva_out_temperature` | °C | Outdoor unit |
| `suction_temperature` | °C | Outdoor unit |
| `discharge_target_temperature` | °C | Outdoor unit |
| `tw1_temperature` | °C | Outdoor unit |
| `tw2_temperature` | °C | Outdoor unit |
| `compressor_frequency` | Hz | Outdoor unit |
| `target_compressor_frequency` | Hz | Outdoor unit |
| `fan_1_speed` | RPM | Outdoor unit |
| `fan_2_speed` | RPM | Outdoor unit |
| `eev_position` | steps | Outdoor unit |
| `power_usage` | W | Outdoor unit |
| `energy_consumption` | Wh | Outdoor unit |
| `leaving_water_temperature` | °C | Indoor unit |
| `return_water_temperature` | °C | Indoor unit |
| `flow_set_point_temperature` | °C | Indoor unit |
| `water_law_target_temperature` | °C | Indoor unit |
| `flow_rate` | L/min | Indoor unit |
| `water_pump_speed` | % | Indoor unit |
| `power_generation` | W | Indoor unit |
| `energy_generation` | Wh | Indoor unit |
| `error_code` | — | Only present on error frames |

## Development

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests/ -v               # run all tests
API_PASSWORD_FILE=gateway-data/api.htpasswd python -m samsungehs_gateway
docker build -t samsung-ehs-gateway .     # build container
```

### Passive NASA capture

From the repository root, start a separate subscriber using the gateway's Compose MQTT settings:

```bash
mkdir -p captures
docker compose run --rm --no-deps \
  -v "$PWD/tools:/app/tools:ro" -v "$PWD/captures:/app/captures" \
  samsung-ehs-gateway python -m tools.capture_nasa
```

Alternatively, run `python -m tools.capture_nasa --host BROKER --topic /heatpump/raw`
with the dependencies installed and `MQTT_USER`/`MQTT_PASSWORD` exported if required.
Wait for **Listening**, note the time of any manual controller changes, then press Ctrl+C
after the follow-up traffic. The utility never publishes or opens the register database.

The console highlights `0x4235`, shows requests, ACKs and other non-telemetry traffic,
and flags invalid packets. Use `--all` to display every parsed packet. Each line in
`captures/<timestamp>.jsonl` records one MQTT delivery with UTC receipt time, retained
flag, exact payload bytes in hex and all frames completed by that delivery. `raw_hex`
is the reassembled binary frame. An empty `frames` array can indicate a fragment or
unrecognized data. Treat decoded temperatures on requests as payloads, not confirmations.
The file grows until stopped; a lost broker connection ends the capture.

### Offline DHW request verification

Run from the repository root with the Python dependencies installed. This tool reads
local captures only. It does not connect to MQTT, the gateway API or SQLite.

```bash
python -m tools.verify_nasa captures/*.jsonl
# Optional offline preview, with a caller-supplied packet number (0–255):
python -m tools.verify_nasa captures/*.jsonl --temperature 54.5 --packet-number 1
```

The verifier reassembles non-retained MQTT payloads and compares single-register
`0x4235` requests byte for byte, including the CRC. Only the comparison uses the
captured source. A preview always uses the [Sentinel JIG Tester request identity](https://github.com/echoDaveD/ehs_sentinel_hacs_integration/blob/762286c406238d6f93a0e4cfb9c06458981a9fbc/custom_components/ehs_sentinel/message_producer.py#L322-L336)
(`8000ff`), normal/request type, and indoor destination `200000`. It never emits
a Wi-Fi kit preview. The preview checks encoding bounds, not deployment-specific
Compose limits, freshness, authorization or cooldown.

Each capture must contain target notifications from the single expected indoor unit.
The verifier stops on invalid parsed frames, conflicting indoor sources, observed
JIG-class sources or mismatched requests. At least one request must match across
the supplied files. The wired-controller capture alone contains only notifications;
it demonstrates half-degree telemetry, not acceptance of half-degree requests.
The four SmartThings exchanges in `tests/test_frame_encoder.py` preserve the
requests, matching empty ACKs and independent indoor reports. These captures do
not prove the JIG address is available or accepted on a live bus.

### Adding New Sensors

Add a `MessageDef` entry to `MESSAGE_REGISTRY` in `samsungehs_gateway/frame_decoder.py`:

```python
0x8204: MessageDef("outdoor_temperature", "temp"),
```

Supported decode types: `temp`, `power`, `energy`, `float`, `int`, `bool`, `enum`, `str`.

## Protocol

This service decodes the Samsung NASA (Network Appliance Serial Architecture) protocol used on the RS485 bus of Samsung EHS heat pumps. The protocol uses `0x32`/`0x34` STX/ETX framing with CRC-16 validation.

## License

[MIT](LICENSE)
