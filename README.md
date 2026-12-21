# Samsung EHS Gateway

Monitor a Samsung EHS heat pump and change its domestic hot water (DHW) setpoint locally.
The gateway decodes Samsung NASA frames from an RS485–MQTT bridge, publishes JSON
and stores observed registers in SQLite for the HTTP API. No Samsung cloud or Home Assistant required.

## Quick start

**The supplied [Compose file](docker-compose.yml) selects `live` mode.** Set `WRITE_MODE`
to `simulated` before first use. Check broker credentials and topics, including leading
slashes. Set `MQTT_TOPIC_DECODED` to `/heatpump/decoded` if that's where your consumers listen.

```bash
umask 077
mkdir -p gateway-data
htpasswd -Bc -C 12 gateway-data/api.htpasswd reader
EHS_MQTT_HOST=your-broker-hostname docker compose up -d --build
curl -u reader http://127.0.0.1:8000/v1/status
```

Use `-c` only when creating the password file. Omit it to add users, then restart
the gateway. Compose stores passwords and SQLite data in `./gateway-data` and
binds the API to loopback. Use HTTPS for remote access.

## MQTT telemetry

`MQTT_TOPIC_RAW` receives binary or hex-encoded frames. `MQTT_TOPIC_DECODED` publishes
retained v1.1 snapshots, merging observations per device. By default, snapshots publish
every 10 seconds per source and frame type and expire after one hour.

```json
{
  "version": 1.1,
  "source": "indoor_unit",
  "destination": "thermostat",
  "frame_type": "dhw",
  "timestamp": "2026-12-19T13:22:33.463Z",
  "raw_length": 20,
  "payload": {
    "dhw_target_temperature": 55.0,
    "dhw_tank_temperature": 50.1
  }
}
```

| Indoor field | Register | Meaning |
|---|---|---|
| `dhw_target_temperature` | `0x4235` | DHW setpoint (°C) |
| `dhw_tank_temperature` | `0x4237` | Measured tank temperature (°C) |

Each field appears once observed. Short DHW reports use `frame_type: "dhw"`;
subsequent `main` snapshots also carry the latest values. See the
[decoder registry](samsungehs_gateway/frame_decoder.py) for all fields and units.

## HTTP API

All endpoints require HTTP Basic authentication. Register reads return only observed values,
without polling the equipment. Missing data returns `404`. After a restart or freshness
timeout, readings are marked `stale` until observed again.

| GET path | Returns |
|---|---|
| `/` | Register Values (default tab): latest observed values by device, units, freshness and last seen time (UTC). Refresh to update. |
| `/?tab=commands` | Command Log tab: all users' accepted commands from SQLite, newest first, 50 per page |
| `/v1/status` | All registers by device |
| `/v1/dhw`, `/v1/dhw/target`, `/v1/dhw/mode` | DHW readings and settings, setpoint or mode |
| `/v1/heating`, `/v1/heating/offset` | Heating readings or water-law adjustment |
| `/v1/commands/{command_id}` | Your recorded command result |

### Change the DHW setpoint

`PUT /v1/dhw/target` is the only write endpoint. Set `WRITABLE_ENDPOINTS` to
`dhw/target` and add the authenticated username to `WRITE_USERS`. An empty allowlist
disables writes. Recreate the container after changing Compose settings.

```bash
curl -u automation -X PUT http://127.0.0.1:8000/v1/dhw/target \
  -H 'Content-Type: application/json' \
  -d '{"temperature":54.5,"expected_temperature":55}'
```

Both temperatures use 0.5 °C steps. The expected value must match a fresh indoor
observation. Both modes enforce temperature limits, maximum change and cooldown.

- `simulated` (application default) validates and records requests without sending commands.
- `live` sends a change once to `MQTT_TOPIC_COMMAND` as a non-retained binary frame
  (QoS 0, five-second expiry). `202 published` confirms a local send, **not equipment
  acceptance**. Check `GET /v1/dhw/target` for the observed result.

Both modes publish non-retained QoS 1 status events to `MQTT_TOPIC_COMMAND_STATUS`
(default `/heatpump/command-status`). Requests never overwrite observations.
The gateway never retries or replays commands, including those with `unknown` delivery.

The gateway appends only accepted changes to `commands.log` beside
`STATE_DB` (`./gateway-data/commands.log` in Compose). Example in UTC:

```text
2026-12-20T20:03:34.916000+00:00 [real] [automation] [/v1/dhw/target] [{"temperature":54.5,"expected_temperature":55.0}]
```

`real` means locally published to MQTT, not confirmed by the heat pump. `simulated`
means accepted without transmission. Rejected, unchanged, pending and uncertain
requests stay out of the file. SQLite remains the command history if file logging
fails; the gateway reports the error without interrupting command processing.

## Development

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests/ -q
```

[MIT License](LICENSE)
