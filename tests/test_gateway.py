"""Gateway behavior at the raw MQTT and authenticated HTTP boundaries."""

import json
import queue
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import ANY, Mock

import bcrypt
import pytest
from fastapi.testclient import TestClient

from samsungehs_gateway.api import create_app
from samsungehs_gateway.mqtt_client import MQTTClient
from samsungehs_gateway.registers import RegisterStore
from test_frame_parser import _build_packet, _make_data


@pytest.fixture
def store(tmp_path):
    state = RegisterStore(str(tmp_path / "test.sqlite3"))
    yield state
    state.close()


@pytest.fixture
def password_file(tmp_path):
    path = tmp_path / "api.htpasswd"
    hashed = bcrypt.hashpw(b"test", bcrypt.gensalt(rounds=4))
    path.write_bytes(b"reader:" + hashed + b"\nautomation:" + hashed + b"\n")
    return str(path)


@pytest.fixture
def api(store, password_file):
    with TestClient(create_app(store, password_file)) as client:
        client.auth = ("reader", "test")
        yield client


def receive(gateway, messages, count=1, *, retained=False, corrupt=False, **kwargs):
    payload = _build_packet(_make_data(messages=bytes.fromhex(messages), capacity=count, **kwargs))
    if corrupt:
        payload = payload[:-3] + bytes([payload[-3] ^ 1]) + payload[-2:]
    broker = Mock()
    msg = SimpleNamespace(payload=payload, topic="heatpump/raw", retain=retained)
    gateway._on_message(broker, None, msg)
    return broker


@pytest.mark.parametrize("resource", [
    "status", "dhw", "dhw/target", "dhw/mode", "heating", "heating/offset", "commands/1",
])
def test_read_only_and_missing(api, resource):
    url = "/v1/" + resource
    assert api.get(url, auth=None).status_code == 401
    assert api.get(url, auth=("reader", "wrong")).status_code == 401
    assert api.get(url, auth=("other", "test")).status_code == 401
    response = api.get(url)
    assert response.status_code == 404
    assert response.json()["detail"]
    assert api.put(url, json={"value": 50}).status_code == (403 if resource == "dhw/target" else 405)


@pytest.fixture
def dry_run(store, password_file, monkeypatch):
    monkeypatch.setenv("WRITE_MODE", "simulated")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    monkeypatch.setenv("WRITE_USERS", "automation")
    with TestClient(create_app(store, password_file, connected=lambda: True)) as client:
        client.auth = ("automation", "test")
        yield client


def simulate(client, temperature=54, expected=55, **kwargs):
    return client.put(
        "/v1/dhw/target",
        json={"temperature": temperature, "expected_temperature": expected}, **kwargs,
    )


def observe_target(store):
    receive(MQTTClient(store), "4235 0226", source=bytes.fromhex("200000"))


def test_homepage_defaults_to_observed_registers(api, store):
    assert api.get("/", auth=None).status_code == 401
    assert "No registers observed yet" in api.get("/").text
    observe_target(store)
    receive(MQTTClient(store), "8238 0000", source=bytes.fromhex("100000"))
    page = api.get("/")
    assert page.headers["cache-control"] == "no-store"
    assert 'aria-current="page">Register Values' in page.text
    assert 'href="?tab=commands"' in page.text
    assert page.text.count("<tr>") == 3
    for field in ("indoor_unit", "200000", "0x4235", "dhw_target_temperature", "55.0", "°C",
                  "outdoor_unit", "100000", "0x8238", "compressor_frequency", ">0</strong> Hz", ">good</span>"):
        assert field in page.text
    with store.command_transaction() as db:
        db.execute("UPDATE registers SET confirmed = 0")
    assert api.get("/").text.count(">stale</span>") == 2


def test_homepage_shares_only_accepted_commands(api, dry_run, store):
    assert api.get("/?tab=commands", auth=None).status_code == 401
    observe_target(store)
    assert simulate(dry_run, temperature=55).json()["status"] == "no_change"
    assert simulate(dry_run, expected=53).json()["status"] == "rejected"
    assert "No accepted commands" in api.get("/?tab=commands").text

    result = simulate(dry_run, temperature=54.5).json()
    page = api.get("/?tab=commands")
    assert 'aria-current="page">Command Log' in page.text
    assert page.status_code == 200
    assert page.headers["content-type"].startswith("text/html")
    assert page.headers["cache-control"] == "no-store"
    assert page.text.count("<tr>") == 2
    for field in ("simulated", "automation", "/v1/dhw/target", "55 °C", "54.5 °C"):
        assert field in page.text
    assert api.get("/v1/commands/" + result["command_id"]).status_code == 404


def test_homepage_pages_newest_first_and_escapes_users(api, store, monkeypatch):
    monkeypatch.setattr("samsungehs_gateway.api._PAGE_SIZE", 1)
    with store.command_transaction() as db:
        db.executemany("""
            INSERT INTO commands (command_id, username, endpoint, source_address, message_id,
                expected_value, requested_value, created_at, status, http_status)
            VALUES (?, ?, 'dhw/target', '200000', 16949, 55, 54, '2026-12-20T20:00:00+00:00', ?, ?)
        """, [
            ("1", "older-user", "simulated", 200), ("2", "<writer>", "published", 202),
            ("3", "pending-user", "publishing", 202), ("4", "unknown-user", "unknown", 503),
        ])
    first = api.get("/?tab=commands").text
    assert "&lt;writer&gt;" in first and "<writer>" not in first and "older-user" not in first
    assert ">real</span>" in first and 'href="?tab=commands&amp;page=2"' in first
    second = api.get("/?tab=commands&page=2").text
    assert "older-user" in second and 'href="?tab=commands&amp;page=1"' in second and "Older" not in second


def test_command_log_appends_accepted_changes_only(store, dry_run, tmp_path):
    observe_target(store)
    path = tmp_path / "commands.log"
    assert simulate(dry_run, auth=("reader", "test")).status_code == 403
    assert simulate(dry_run, temperature=54.25).status_code == 422
    assert simulate(dry_run, temperature=55).json()["status"] == "no_change"
    assert not path.exists()
    path.write_text("previous entry\n")
    first = simulate(dry_run, temperature=54.5).json()
    second = simulate(dry_run, expected=53).json()
    assert second["status"] == "rejected"
    assert path.read_text().splitlines() == [
        "previous entry",
        f"{first['created_at']} [simulated] [automation] [/v1/dhw/target] "
        '[{"temperature":54.5,"expected_temperature":55.0}]',
    ]


def test_command_log_failure_preserves_sqlite_result(store, dry_run, tmp_path, caplog):
    observe_target(store)
    (tmp_path / "commands.log").mkdir()
    result = simulate(dry_run).json()
    assert result["status"] == "simulated"
    assert result["command_id"] in caplog.text
    assert dry_run.get("/v1/commands/" + result["command_id"]).json() == result


def test_default_mode_never_calls_configured_publisher(store, password_file, monkeypatch):
    monkeypatch.delenv("WRITE_MODE", raising=False)
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    monkeypatch.setenv("WRITE_USERS", "automation")
    observe_target(store)
    publish = Mock()
    gateway = MQTTClient(store)
    gateway._client = Mock()
    gateway._client.publish.return_value.rc = 0
    with TestClient(create_app(
        store, password_file, connected=lambda: True, publish=publish, on_status=gateway.publish_status,
    )) as client:
        result = simulate(client, auth=("automation", "test")).json()
        assert result["status"] == "simulated" and not result["transmitted"]
    publish.assert_not_called()
    gateway._client.publish.assert_called_once()
    event = gateway._client.publish.call_args
    assert event.args == ("/heatpump/command-status",)
    assert json.loads(event.kwargs["payload"]) == result


def test_status_failure_does_not_retry_or_mask_command(store, password_file, monkeypatch, caplog, tmp_path):
    monkeypatch.setenv("WRITE_MODE", "live")
    monkeypatch.setenv("MQTT_TOPIC_COMMAND", "/heatpump/command-test")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    monkeypatch.setenv("WRITE_USERS", "automation")
    observe_target(store)
    gateway = MQTTClient(store)
    gateway._client = Mock()
    gateway._client.publish.side_effect = OSError("status unavailable")
    publish = Mock(return_value=True)
    with TestClient(create_app(
        store, password_file, connected=lambda: True, publish=publish, on_status=gateway.publish_status,
    )) as client:
        result = simulate(client, auth=("automation", "test")).json()
    assert result["status"] == "published"
    assert (tmp_path / "commands.log").read_text().splitlines() == [
        f"{result['created_at']} [real] [automation] [/v1/dhw/target] "
        '[{"temperature":54.0,"expected_temperature":55.0}]',
    ]
    publish.assert_called_once()
    assert gateway._client.publish.call_count == 2
    assert result["command_id"] in caplog.text


def test_upgrade_keeps_mqtt_history_and_packet_sequence(tmp_path, password_file, monkeypatch):
    path = str(tmp_path / "published.sqlite3")
    db = sqlite3.connect(path)
    with db:
        db.execute("""
            CREATE TABLE commands AS SELECT 'old' command_id, 'automation' username,
                'dhw/target' endpoint, '200000' source_address, 0x4235 message_id,
                55 expected_value, 54 requested_value, 55 previous_value,
                '2026-01-01T00:00:00+00:00' created_at, 'test_published' status,
                202 http_status, NULL error, 5 packet_number, '2026-01-01T00:00:01+00:00' published_at
        """)
    db.close()
    monkeypatch.setenv("WRITE_MODE", "live")
    monkeypatch.setenv("MQTT_TOPIC_COMMAND", "/isolated/dhw")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    monkeypatch.setenv("WRITE_USERS", "automation")
    upgraded = RegisterStore(path)
    try:
        observe_target(upgraded)
        publish = Mock(return_value=True)
        with TestClient(create_app(upgraded, password_file, connected=lambda: True, publish=publish)) as client:
            client.auth = ("automation", "test")
            old = client.get("/v1/commands/old").json()
            assert old["status"] == "published" and old["transmitted"]
            assert old["packet_number"] == 5 and old["published_at"] == "2026-01-01T00:00:01+00:00"
            assert simulate(client).status_code == 202
            publish.assert_called_once_with(54, 6, ANY)
    finally:
        upgraded.close()


def test_upgrade_preserves_command_history_and_cooldown(tmp_path, password_file, monkeypatch):
    path = str(tmp_path / "legacy.sqlite3")
    db = sqlite3.connect(path)
    with db:
        db.execute("""
            CREATE TABLE commands (
                command_id TEXT PRIMARY KEY, username TEXT, idempotency_key TEXT NOT NULL,
                endpoint TEXT, source_address TEXT, message_id INTEGER, expected_value INTEGER,
                requested_value INTEGER, previous_value REAL, created_at TEXT, status TEXT,
                http_status INTEGER, error TEXT, UNIQUE(username, idempotency_key)
            )
        """)
        db.execute("""
            INSERT INTO commands VALUES ('old', 'automation', 'test', 'dhw/target', '200000',
                0x4235, 55, 54, 55, ?, 'dry_run', 200, NULL)
        """, (datetime.now(timezone.utc).isoformat(),))
    db.close()
    monkeypatch.setenv("WRITE_MODE", "simulated")
    monkeypatch.setenv("WRITE_USERS", "automation")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    upgraded = RegisterStore(path)
    try:
        observe_target(upgraded)
        with TestClient(create_app(upgraded, password_file, connected=lambda: True)) as client:
            client.auth = ("automation", "test")
            assert client.get("/v1/commands/old").json()["requested_value"] == 54
            response = simulate(client)
            assert response.status_code == 429
            assert response.json()["command_id"] != "old"
    finally:
        upgraded.close()


def test_dry_run_is_atomic_and_does_not_change_observations(store, dry_run, monkeypatch):
    observe_target(store)
    before = store.snapshot()
    publish = Mock()
    monkeypatch.setattr("paho.mqtt.client.Client.publish", publish)
    with ThreadPoolExecutor(max_workers=3) as pool:
        responses = list(pool.map(lambda _: simulate(dry_run), range(3)))
    assert sorted(r.status_code for r in responses) == [200, 429, 429]
    assert len({r.json()["command_id"] for r in responses}) == 3
    result = next(r.json() for r in responses if r.status_code == 200)
    assert result["status"] == "simulated" and result["validated"] and not result["transmitted"]
    assert result["previous_value"] == 55 and result["requested_value"] == 54
    url = "/v1/commands/" + result["command_id"]
    assert dry_run.get(url).json() == result
    assert dry_run.get(url, auth=("reader", "test")).status_code == 404
    assert simulate(dry_run, temperature=53).status_code == 429
    assert simulate(dry_run, 55).json()["status"] == "no_change"
    assert store.snapshot() == before
    publish.assert_not_called()


def test_dry_run_access_and_input(dry_run, store):
    observe_target(store)
    assert simulate(dry_run, auth=None).status_code == 401
    assert simulate(dry_run, auth=("reader", "test")).status_code == 403
    assert dry_run.put("/v1/dhw/mode", json={}).status_code == 405
    for value in (54.25, 54.50000001, "54", True, 71):
        assert simulate(dry_run, temperature=value).status_code == 422
    for body in ({"temperature": 54}, {"temperature": 54, "expected_temperature": 55, "live": True}):
        assert dry_run.put("/v1/dhw/target", json=body).status_code == 422
    assert simulate(dry_run).status_code == 200


def test_half_degree_dry_run_preserves_observation_and_limits(store, dry_run):
    receive(MQTTClient(store), "4065 01 4066 01 4235 022b", 3, source=bytes.fromhex("200000"))
    assert simulate(dry_run, 55.5, 55.5).status_code == 422
    assert simulate(dry_run, 54.5, 55).status_code == 409
    result = simulate(dry_run, 54.5, 55.5).json()
    assert result["status"] == "simulated" and not result["transmitted"]
    assert result["previous_value"] == result["expected_value"] == 55.5
    assert result["requested_value"] == 54.5
    assert dry_run.get("/v1/commands/" + result["command_id"]).json() == result
    assert dry_run.get("/v1/dhw/target").json()["registers"][0]["value"] == 55.5


def test_retry_rechecks_observations_and_preserves_rejection(store, dry_run):
    missing = simulate(dry_run)
    assert missing.status_code == 409
    assert "previous_value" not in missing.json()
    observe_target(store)
    retry = simulate(dry_run)
    assert retry.status_code == 200
    assert retry.json()["command_id"] != missing.json()["command_id"]
    assert dry_run.get("/v1/commands/" + missing.json()["command_id"]).json() == missing.json()
    for temp, expected, status in [(54, 53, 409), (56, 55, 422), (49, 55, 422)]:
        response = simulate(dry_run, temp, expected)
        assert response.status_code == status
        data = response.json()
        assert data["status"] == "rejected" and data["detail"] and not data["transmitted"]
        assert dry_run.get("/v1/commands/" + data["command_id"]).json() == data
    receive(MQTTClient(store), "4235 0226", source=bytes.fromhex("200001"))
    assert simulate(dry_run).status_code == 409


def test_dry_run_freshness_and_restart(store, dry_run, tmp_path, password_file, monkeypatch):
    observe_target(store)
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime.now(timezone.utc) + timedelta(seconds=61)
    monkeypatch.setattr("samsungehs_gateway.commands.datetime", clock)
    assert dry_run.get("/v1/dhw/target").json()["registers"][0]["quality"] == "good"
    stale = simulate(dry_run)
    assert stale.status_code == 409 and "stale" in stale.json()["detail"]
    store.close()
    assert simulate(dry_run).status_code == 503
    restored = RegisterStore(str(tmp_path / "test.sqlite3"))
    try:
        monkeypatch.setattr("samsungehs_gateway.commands.datetime", datetime)
        with TestClient(create_app(restored, password_file, connected=lambda: True)) as client:
            client.auth = ("automation", "test")
            assert client.get("/v1/commands/" + stale.json()["command_id"]).json() == stale.json()
            assert simulate(client).status_code == 409
            observe_target(restored)
            assert simulate(client).status_code == 200
    finally:
        restored.close()


@pytest.mark.parametrize(("variable", "value"), [
    ("WRITE_MODE", "disabled"), ("WRITE_MODE", "mqtt-test"), ("WRITE_MODE", "dry-run"),
    ("WRITE_MODE", "live"), ("WRITABLE_ENDPOINTS", "*"), ("WRITABLE_ENDPOINTS", "dhw/mode"),
    ("WRITE_USERS", "*"), ("DHW_TARGET_MAX", "71"), ("WRITE_STATE_MAX_AGE", "0"),
    ("WRITE_VERIFY_RETRIES", "6"), ("WRITE_VERIFY_TIMEOUT", "0"),
])
def test_unsupported_configuration_fails_closed(store, password_file, monkeypatch, variable, value):
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError):
        create_app(store, password_file)


def test_dry_run_requires_allowlists_and_connection(store, password_file, monkeypatch):
    observe_target(store)
    monkeypatch.setenv("WRITE_MODE", "simulated")
    monkeypatch.setenv("WRITE_USERS", "automation")
    monkeypatch.delenv("WRITABLE_ENDPOINTS", raising=False)
    with TestClient(create_app(store, password_file)) as client:
        assert simulate(client, auth=("automation", "test")).status_code == 403
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    with TestClient(create_app(store, password_file)) as client:
        assert simulate(client, auth=("automation", "test")).status_code == 503


@pytest.fixture
def test_transport(store, password_file, monkeypatch):
    monkeypatch.setenv("WRITE_MODE", "live")
    monkeypatch.setenv("MQTT_TOPIC_COMMAND", "/isolated/dhw")
    monkeypatch.setenv("WRITE_USERS", "automation")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    gateway = MQTTClient(store)
    gateway._client = Mock()
    gateway._client.is_connected.return_value = True
    receive(gateway, "4235 0226", source=bytes.fromhex("200000"))
    with TestClient(create_app(
        store, password_file, connected=gateway.is_connected, publish=gateway.publish_target,
    )) as client:
        client.auth = ("automation", "test")
        yield client, gateway


@pytest.mark.parametrize(("setting", "value"), [
    ("MQTT_TOPIC_COMMAND", ""), ("MQTT_TOPIC_COMMAND", "/heatpump/+"),
    ("MQTT_TOPIC_COMMAND", "  "), ("MQTT_TOPIC_COMMAND", "/heatpump/#"),
    ("MQTT_TOPIC_RAW", "/heatpump/#"), ("MQTT_TOPIC_DECODED", "/heatpump/command-test"),
    ("MQTT_TOPIC_COMMAND_STATUS", "/heatpump/command-test"),
    ("MQTT_TOPIC_COMMAND_STATUS", "/heatpump/+"),
    ("MQTT_TOPIC_DECODED", "/heatpump/command-status"),
])
def test_command_topic_must_be_isolated(store, monkeypatch, setting, value):
    monkeypatch.setenv("WRITE_MODE", "live")
    monkeypatch.setenv("MQTT_TOPIC_COMMAND", "/heatpump/command-test")
    monkeypatch.setenv(setting, value)
    with pytest.raises(ValueError, match="topic|MQTT_TOPIC_COMMAND"):
        MQTTClient(store)


def test_reconnect_and_service_tool_block_publication(test_transport):
    client, gateway = test_transport
    gateway._on_disconnect(gateway._client, None, Mock(), Mock())
    receive(gateway, "4235 0226", source=bytes.fromhex("200000"), retained=True)
    assert simulate(client).status_code == 503
    receive(gateway, "4235 0226", source=bytes.fromhex("200000"))
    receive(gateway, "4235 0226", source=bytes.fromhex("80ff00"), pkt_data_type=0x13)
    result = simulate(client)
    assert result.status_code == 503 and "Service tool" in result.json()["detail"]
    assert result.json()["transmitted"] is False
    gateway._client.publish.assert_not_called()


def test_timeout_is_not_retried_or_confirmed(test_transport, tmp_path):
    client, gateway = test_transport
    info = gateway._client.publish.return_value
    info.rc = 0
    info.is_published.return_value = False
    result = simulate(client)
    assert result.status_code == 503
    assert result.json()["status"] == "unknown" and result.json()["transmitted"] is None
    assert simulate(client).status_code == 429
    assert not (tmp_path / "commands.log").exists()
    gateway._client.publish.assert_called_once()


def test_next_quiet_boundary_resets_on_raw_activity(test_transport, monkeypatch):
    client, gateway = test_transport
    clock = Mock()
    clock.monotonic.return_value = 12.8
    monkeypatch.setattr("samsungehs_gateway.mqtt_client.time", clock)
    gateway._last_raw = 10.0
    gateway._client.publish.return_value.rc = 0
    waits = []

    def wait(seconds):
        waits.append(seconds)
        if len(waits) == 1:
            clock.monotonic.return_value = 13.0
            receive(gateway, "4237 01c2", corrupt=True)
        elif len(waits) == 2:
            clock.monotonic.return_value = 13.1
            gateway._on_message(Mock(), None, SimpleNamespace(topic="raw", payload=b"\x32", retain=False))
        elif len(waits) == 3:
            clock.monotonic.return_value = 13.2
            receive(gateway, "4237 01c2", retained=True)
        else:
            assert len(waits) == 4
            clock.monotonic.return_value += seconds

    monkeypatch.setattr(gateway._bus, "wait", wait)
    assert simulate(client).status_code == 202
    assert waits == pytest.approx([10, 0.25, 0.25, 0.15])
    assert clock.monotonic.return_value == pytest.approx(13.35)
    gateway._client.publish.assert_called_once()


def test_missed_boundary_sends_once_at_deadline(test_transport, monkeypatch, caplog):
    client, gateway = test_transport
    clock = Mock()
    clock.monotonic.return_value = 100.0
    monkeypatch.setattr("samsungehs_gateway.mqtt_client.time", clock)
    gateway._last_raw = 97.0

    def wait(seconds):
        assert seconds == 10
        gateway._client.publish.assert_not_called()
        clock.monotonic.return_value += seconds

    monkeypatch.setattr(gateway._bus, "wait", wait)
    gateway._client.publish.return_value.rc = 0
    result = simulate(client)
    assert result.status_code == 202
    assert result.json()["verification"] == "pending"
    assert "No quiet Samsung bus window in 10s" in caplog.text
    gateway._client.publish.assert_called_once()


@pytest.mark.parametrize(("value", "status"), [("021c", "no_change"), ("0208", "rejected")])
@pytest.mark.parametrize("timeout", [0.05, 10])
def test_target_rechecked_before_send(test_transport, monkeypatch, value, status, timeout):
    client, gateway = test_transport
    monkeypatch.setattr("samsungehs_gateway.mqtt_client.BUS_WAIT_SECONDS", timeout)
    original = gateway._bus.wait
    waits = []

    def wait(seconds):
        if not waits:
            waits.append(seconds)
            receive(gateway, f"4235 {value}", source=bytes.fromhex("200000"))
        else:
            original(seconds)

    monkeypatch.setattr(gateway._bus, "wait", wait)
    assert simulate(client).json()["status"] == status
    gateway._client.publish.assert_not_called()


def test_ack_matches_current_packet_but_does_not_confirm_target(test_transport, caplog):
    client, gateway = test_transport
    gateway._client.publish.return_value.rc = 0
    result = simulate(client).json()
    caplog.set_level("INFO")
    ack = dict(source=bytes.fromhex("200000"), dest=bytes.fromhex("8000ff"), pkt_data_type=0x16)
    receive(gateway, "", count=0, pkt_num=1, **ack)
    receive(gateway, "", count=0, pkt_num=0, retained=True, **ack)
    receive(gateway, "", count=0, pkt_num=0, corrupt=True, **ack)
    assert "DHW ACK" not in caplog.text
    receive(gateway, "", count=0, pkt_num=0, **ack)
    assert "DHW ACK packet=0" in caplog.text
    assert client.get("/v1/commands/" + result["command_id"]).json()["verification"] == "pending"


@pytest.fixture
def verification(store, password_file, monkeypatch):
    monkeypatch.setenv("WRITE_MODE", "live")
    monkeypatch.setenv("MQTT_TOPIC_COMMAND", "/isolated/dhw")
    monkeypatch.setenv("WRITE_USERS", "automation")
    monkeypatch.setenv("WRITABLE_ENDPOINTS", "dhw/target")
    monkeypatch.setenv("WRITE_COOLDOWN", "1")
    monkeypatch.setenv("WRITE_VERIFY_TIMEOUT", "2")
    monkeypatch.setenv("WRITE_VERIFY_RETRIES", "1")
    gateway = MQTTClient(store)
    gateway._client = Mock()
    events = queue.Queue()
    packets = []

    def publish(topic, payload, **kwargs):
        if topic == "/isolated/dhw":
            packets.append(payload)
        else:
            assert topic == "/heatpump/command-status"
            events.put(json.loads(payload))
        return Mock(rc=0)

    gateway._client.publish.side_effect = publish
    receive(gateway, "4235 0226", source=bytes.fromhex("200000"))
    with TestClient(create_app(
        store, password_file, connected=gateway.is_connected, publish=gateway.publish_target,
        on_status=gateway.publish_status,
    )) as client:
        client.auth = ("automation", "test")
        result = simulate(client).json()
        assert events.get(timeout=1)["status"] == "publishing"
        assert events.get(timeout=1) == result
        assert result["verification"] == "pending" and result["attempts"] == 1
        yield client, gateway, events, packets, "/v1/commands/" + result["command_id"]


@pytest.mark.parametrize("applied", [True, False])
def test_retry_needs_new_readback_and_reports_outcome(verification, applied, caplog):
    client, gateway, events, packets, history = verification
    indoor = bytes.fromhex("200000")
    receive(gateway, "4235 0226", source=indoor)
    with pytest.raises(queue.Empty):
        events.get(timeout=1.1)
    receive(gateway, "4237 01c2", source=indoor)
    retry = events.get(timeout=3)
    assert retry["verification"] == "pending" and retry["attempts"] == 2
    assert retry["packet_number"] == 1 and len(packets) == 2 and packets[0] != packets[1]
    receive(gateway, "4235 021c" if applied else "4235 0226", source=indoor)
    result = events.get(timeout=2)
    assert result == client.get(history).json()
    assert result["equipment_confirmed"] is applied
    assert result["transmitted"] and result["attempts"] == 2 and len(packets) == 2
    if applied:
        assert result["verification"] == "confirmed" and "alert" not in result
    else:
        assert result["verification"] == "failed" and "exhausted" in result["detail"]
        assert result["alert"] == "dhw_target_verification_failed"
        assert result["command_id"] in caplog.text


def test_no_fresh_target_alerts_without_resending(verification):
    client, gateway, events, packets, history = verification
    indoor = bytes.fromhex("200000")
    receive(gateway, "4235 021c", source=indoor, retained=True)
    receive(gateway, "4235 021c", source=indoor, pkt_data_type=0x13)
    receive(gateway, "4237 021c", source=indoor)
    result = events.get(timeout=4)
    assert result == client.get(history).json()
    assert result["alert"] and "Timed out" in result["detail"]
    assert len(packets) == 1


def test_confirmation_during_retry_bus_wait_avoids_duplicate(verification):
    client, gateway, events, packets, history = verification
    indoor = bytes.fromhex("200000")
    receive(gateway, "4235 0226", source=indoor)
    with pytest.raises(queue.Empty):
        events.get(timeout=1.1)
    receive(gateway, "4235 021c", source=indoor)
    result = events.get(timeout=2)
    assert result == client.get(history).json()
    assert result["equipment_confirmed"] and result["attempts"] == 1
    assert result["packet_number"] == 0 and len(packets) == 1


def test_retry_respects_service_tool_block(verification):
    client, gateway, events, packets, history = verification
    receive(gateway, "4235 0226", source=bytes.fromhex("80ff00"), pkt_data_type=0x13)
    receive(gateway, "4235 0226", source=bytes.fromhex("200000"))
    result = events.get(timeout=3)
    assert result == client.get(history).json()
    assert result["alert"] and "Service tool" in result["detail"]
    assert len(packets) == 1


def test_pending_verification_is_not_replayed(verification, store):
    _, _, _, packets, history = verification
    store.close()
    restored = RegisterStore(str(store.path))
    try:
        recovered = MQTTClient(restored)
        recovered._client = Mock()
        recovered._client.publish.return_value.rc = 0
        recovered._on_connect(recovered._client, None, None, 0)
        recovered._client.publish.assert_called_once()
        event = recovered._client.publish.call_args
        assert event.args == ("/heatpump/command-status",)
        result = json.loads(event.kwargs["payload"])
        assert history.endswith(result["command_id"])
        assert result["verification"] == "failed" and result["alert"]
        assert len(packets) == 1
    finally:
        restored.close()


@pytest.mark.parametrize("value", ["021c", "0208"])
def test_changed_target_during_cooldown_cancels_retry(verification, value):
    client, gateway, events, packets, history = verification
    indoor = bytes.fromhex("200000")
    receive(gateway, "4235 0226", source=indoor)
    receive(gateway, f"4235 {value}", source=indoor)
    result = events.get(timeout=2)
    assert result == client.get(history).json()
    assert result["equipment_confirmed"] == (value == "021c")
    assert ("alert" in result) == (value == "0208")
    assert len(packets) == 1


def test_only_one_publish_in_flight(test_transport):
    client, gateway = test_transport
    entered, release = threading.Event(), threading.Event()
    info = gateway._client.publish.return_value
    info.rc = 0
    info.is_published.return_value = True

    def wait(timeout):
        entered.set()
        assert release.wait(timeout)

    info.wait_for_publish.side_effect = wait
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(simulate, client)
        try:
            assert entered.wait(2)
            assert simulate(client).status_code == 409
        finally:
            release.set()
        assert future.result().status_code == 202
    gateway._client.publish.assert_called_once()
    assert gateway._client.publish.call_args.args == ("/isolated/dhw",)


def test_unfinished_attempt_is_never_replayed(test_transport, store, tmp_path):
    client, gateway = test_transport
    gateway._client.publish.return_value.rc = 0
    command_id = simulate(client).json()["command_id"]
    with store.command_transaction() as db:
        db.execute("UPDATE commands SET status='publishing', published_at=NULL")
    store.close()
    restored = RegisterStore(str(tmp_path / "test.sqlite3"))
    try:
        assert restored.command("automation", command_id)["status"] == "unknown"
        recovered = MQTTClient(restored)
        recovered._client = Mock()
        recovered._client.publish.return_value.rc = 0
        for _ in range(2):
            recovered._on_connect(recovered._client, None, None, 0)
        recovered._client.publish.assert_called_once()
        event = recovered._client.publish.call_args
        assert event.args == ("/heatpump/command-status",)
        result = json.loads(event.kwargs["payload"])
        assert result["command_id"] == command_id and result["status"] == "unknown"
    finally:
        restored.close()
    gateway._client.publish.assert_called_once()


def test_invalid_password_file_fails_closed(store, tmp_path):
    path = tmp_path / "api.htpasswd"
    with pytest.raises(FileNotFoundError):
        create_app(store, str(path))
    for data in ("", "user:plaintext", "user:" + "x" * 60):
        path.write_text(data)
        with pytest.raises(ValueError):
            create_app(store, str(path))


def test_live_observations_not_merged_or_throttled(store, api, monkeypatch):
    monkeypatch.setenv("BROADCAST_INTERVAL", "10")
    gateway = MQTTClient(store)
    indoor = bytes.fromhex("200000")
    broker = receive(gateway, "4235 01f4 4237 01c2 4066 00 4248 ffd8", 4, source=indoor)
    broker.publish.assert_not_called()
    dhw = api.get("/v1/dhw").json()["registers"]
    assert {r["name"]: r["value"] for r in dhw} == {
        "dhw_mode": 0, "dhw_target_temperature": 50, "dhw_tank_temperature": 45,
    }
    assert api.get("/v1/dhw/mode").json()["registers"][0]["value"] == 0
    offset = api.get("/v1/heating/offset").json()["registers"][0]
    assert offset["value"] == -4 and offset["source"] == "indoor_unit"
    assert api.get("/v1/heating").json()["registers"] == [offset]
    receive(gateway, "4235 0226", source=indoor, pkt_data_type=0x15)
    changed = api.get("/v1/dhw/target").json()["registers"][0]
    assert changed["previous_value"] == 50 and changed["value"] == 55
    receive(gateway, "4235 0226", source=indoor)
    again = api.get("/v1/dhw/target").json()["registers"][0]
    assert again["previous_value"] == 50
    assert again["last_changed"] == changed["last_changed"]
    assert again["last_seen"] > changed["last_seen"]
    assert api.get("/v1/heating/offset").json()["registers"] == [offset]
    gateway._flush(broker)
    assert broker.publish.call_count == 2
    snapshots = {}
    for call in broker.publish.call_args_list:
        snapshot = json.loads(call.kwargs["payload"])
        snapshots[snapshot["frame_type"]] = snapshot["payload"]
    assert snapshots["mode"] == {
        "water_law_target_temperature": -4.0, "dhw_target_temperature": 50.0, "dhw_tank_temperature": 45.0,
    }
    assert snapshots["dhw"] == {**snapshots["mode"], "dhw_target_temperature": 55.0}
    args = broker.publish.call_args.kwargs
    assert args["retain"] and args["properties"].MessageExpiryInterval == 3600


def test_short_dhw_reports_publish_only_observed_temperatures(store, monkeypatch):
    monkeypatch.setenv("BROADCAST_INTERVAL", "0")
    gateway = MQTTClient(store)
    indoor = bytes.fromhex("200000")
    receive(gateway, "4235 0226", source=indoor, pkt_data_type=0x13).publish.assert_not_called()
    receive(gateway, "4235 0226 00", source=indoor).publish.assert_not_called()
    tank = receive(gateway, "4237 01c7", source=indoor)
    assert json.loads(tank.publish.call_args.kwargs["payload"])["payload"] == {"dhw_tank_temperature": 45.5}
    target = receive(gateway, "4235 022b", source=indoor)
    assert json.loads(target.publish.call_args.kwargs["payload"])["payload"] == {
        "dhw_target_temperature": 55.5, "dhw_tank_temperature": 45.5,
    }


def test_rejected_frames_and_retained_replays(store, api):
    gateway = MQTTClient(store)
    receive(gateway, "4235 0226", corrupt=True)
    receive(gateway, "4235 0226", retained=True)
    receive(gateway, "4235 0226", pkt_data_type=0x13)
    receive(gateway, "4235 0226 4237 00", 2)
    receive(gateway, "4235 0226 00")
    packet = _build_packet(_make_data(messages=bytes.fromhex("4235 0226")))
    for payload, retained in [(packet[:10], True), (packet[10:], False)]:
        msg = SimpleNamespace(payload=payload, topic="heatpump/raw", retain=retained)
        gateway._on_message(Mock(), None, msg)
    assert api.get("/v1/status").status_code == 404


def test_age_expires_without_refreshing_on_read(store, api, monkeypatch):
    receive(MQTTClient(store), "4235 01f4")
    observed = api.get("/v1/dhw/target").json()["registers"][0]
    clock = Mock(wraps=datetime)
    clock.now.return_value = datetime.now(timezone.utc) + timedelta(seconds=301)
    monkeypatch.setattr("samsungehs_gateway.registers.datetime", clock)
    assert api.get("/v1/dhw/target").json()["registers"] == [{**observed, "quality": "stale"}]


def test_restart_requires_confirmation_per_address(store, tmp_path):
    gateway = MQTTClient(store)
    receive(gateway, "8204 0000")
    receive(gateway, "8204 fff6", source=bytes.fromhex("100001"))
    store.close()
    restored = RegisterStore(str(tmp_path / "test.sqlite3"))
    try:
        assert [r["quality"] for r in restored.snapshot()] == ["stale", "stale"]
        receive(MQTTClient(restored), "8204 000a")
        first, second = restored.snapshot()
        assert first["quality"] == "good" and first["previous_value"] == 0
        assert second["quality"] == "stale" and second["value"] == -1
    finally:
        restored.close()


def test_database_failure_does_not_suppress_mqtt(store, api, monkeypatch):
    monkeypatch.setenv("BROADCAST_INTERVAL", "0")
    gateway = MQTTClient(store)
    monkeypatch.setattr(store, "observe", Mock(side_effect=sqlite3.OperationalError("disk full")))
    broker = receive(gateway, "8204 000a 8238 003c 8237 002a", 3)
    broker.publish.assert_called_once()
    assert json.loads(broker.publish.call_args.kwargs["payload"])["payload"]["outdoor_temperature"] == 1
    store.close()
    assert api.get("/v1/status").status_code == 503
