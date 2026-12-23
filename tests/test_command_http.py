"""Black-box HTTP safeguards and MQTT wire checks against a private loopback broker."""

import getpass
import json
import os
import queue
import shutil
import socket
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path

import bcrypt
import httpx
import paho.mqtt.client as mqtt
import pytest

from samsungehs_gateway.frame_parser import FrameParser, NasaMessage

URL = "/v1/dhw/target"
TOPIC = "/heatpump/command-test"
STATUS_TOPIC = "/heatpump/command-status"
BODY = {"temperature": 54.5, "expected_temperature": 55}


@pytest.fixture(scope="module")
def local_api(request):
    user = os.getenv("GATEWAY_TEST_USER")
    if not user:
        client, _ = request.getfixturevalue("gateway")
        yield client
        return
    print("Checking the running API at http://127.0.0.1:8000")
    password = getpass.getpass("Local gateway API password: ")
    with httpx.Client(
        base_url="http://127.0.0.1:8000", auth=(user, password), trust_env=False,
    ) as client:
        yield client


@pytest.mark.parametrize("invalid", [
    {"temperature": 54.25}, {"temperature": "55"}, {"temperature": True},
    {"expected_temperature": 55.25}, {"temperature": 71}, {"live": True},
])
def test_local_api_rejects_invalid_inputs(local_api, invalid):
    body = {"temperature": 55, "expected_temperature": 55, **invalid}
    assert local_api.put(URL, json=body).status_code == 422


def test_local_api_guards(local_api, request):
    assert local_api.put(URL, auth=None, json={}).status_code == 401
    assert local_api.put("/v1/dhw/mode", json={}).status_code == 405
    assert local_api.put(URL, json={"temperature": 54}).status_code == 422
    response = local_api.get(URL)
    assert response.status_code == 200, response.text
    targets = response.json()["registers"]
    assert len(targets) == 1 and targets[0]["address"] == "200000"
    current = targets[0]["value"]
    result = local_api.put(URL, json={"temperature": current, "expected_temperature": current})
    assert result.status_code == 200, result.text
    assert result.json()["status"] == "no_change" and not result.json()["transmitted"]
    if not os.getenv("GATEWAY_TEST_USER"):
        _, messages = request.getfixturevalue("gateway")
        assert read_status(messages) == result.json()


def read_status(messages):
    message = messages.get(timeout=3)
    assert message.topic == STATUS_TOPIC and message.qos == 1 and not message.retain
    return json.loads(message.payload)


def _port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="module")
def gateway(tmp_path_factory):
    if not shutil.which("mosquitto"):
        pytest.skip("Install Mosquitto to run the isolated HTTP/MQTT tests")
    work = tmp_path_factory.mktemp("gateway")
    hashed = bcrypt.hashpw(b"test", bcrypt.gensalt(rounds=4))
    passwords = work / "api.htpasswd"
    passwords.write_bytes(b"reader:" + hashed + b"\nwriter:" + hashed + b"\n")
    with ExitStack() as stack:
        def start(*args, **kwargs):
            proc = subprocess.Popen(args, **kwargs)
            stack.callback(proc.wait, timeout=10)
            stack.callback(proc.terminate)
            return proc

        port = _port()
        broker = start("mosquitto", "-p", str(port))
        monitor = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv5)
        for _ in range(100):
            assert broker.poll() is None, "Temporary broker exited"
            try:
                monitor.connect("127.0.0.1", port)
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            pytest.fail("Temporary broker did not start")

        messages = queue.Queue()
        subscribed = threading.Event()
        def record_message(client, userdata, msg):
            messages.put(msg)
            if msg.topic == STATUS_TOPIC and json.loads(msg.payload)["status"] == "publishing":
                # Give the sender a fresh burst boundary even if the fixture has been idle.
                client.publish("/heatpump/raw", b"\x00")

        monitor.on_message = record_message
        monitor.on_subscribe = lambda *args: subscribed.set()
        monitor.loop_start()
        stack.callback(monitor.loop_stop)
        stack.callback(monitor.disconnect)
        monitor.subscribe("#", options=mqtt.SubscribeOptions(qos=1, noLocal=True, retainAsPublished=True))
        assert subscribed.wait(3)

        api_port = _port()
        # Do not inherit broker destinations, credentials, or policy from the developer's shell.
        process = start(
            sys.executable, "-m", "samsungehs_gateway", cwd=Path(__file__).resolve().parents[1],
            env={
                "PATH": os.environ["PATH"], "API_PORT": str(api_port), "API_PASSWORD_FILE": str(passwords),
                "STATE_DB": str(work / "state.sqlite3"), "MQTT_HOST": "127.0.0.1", "MQTT_PORT": str(port),
                "MQTT_TOPIC_RAW": "/heatpump/raw", "MQTT_TOPIC_COMMAND": TOPIC,
                "BROADCAST_INTERVAL": "0",
                "WRITE_MODE": "live", "WRITABLE_ENDPOINTS": "dhw/target", "WRITE_USERS": "writer",
                "DHW_TARGET_MIN": "35", "DHW_TARGET_MAX": "60", "DHW_TARGET_MAX_CHANGE": "10",
                "WRITE_STATE_MAX_AGE": "300", "WRITE_COOLDOWN": "60",
            },
        )
        client = stack.enter_context(httpx.Client(
            base_url=f"http://127.0.0.1:{api_port}", auth=("writer", "test"), trust_env=False,
        ))
        for _ in range(100):
            assert process.poll() is None, "Gateway exited during startup"
            try:
                if client.get(URL).status_code == 404:
                    break
            except httpx.ConnectError:
                pass
            time.sleep(0.05)
        else:
            pytest.fail("Gateway API did not start")
        for _ in range(5):
            monitor.publish("/heatpump/raw", bytes.fromhex("320012200000b300ffc01443014235022663cf34"))
            try:
                decoded = messages.get(timeout=1)
                break
            except queue.Empty:
                continue
        else:
            pytest.fail("Gateway did not publish the observed DHW target")
        assert decoded.topic == "heatpump/decoded" and decoded.retain
        assert json.loads(decoded.payload)["payload"] == {"dhw_target_temperature": 55.0}
        yield client, messages


@pytest.mark.parametrize(("body", "status"), [
    ({}, 422),
    ({**BODY, "temperature": 34.5}, 422),
    ({**BODY, "temperature": 60.5}, 422),
    ({**BODY, "temperature": 44.5}, 422),
    ({**BODY, "expected_temperature": 54}, 409),
    ({**BODY, "topic": "/other"}, 422),
    ({**BODY, "temperature": 55}, 200),
])
def test_input_and_policy(gateway, body, status):
    client, messages = gateway
    response = client.put(URL, json=body)
    assert response.status_code == status
    if status == 200:
        assert response.json()["status"] == "no_change"
    if "command_id" in response.json():
        assert read_status(messages) == response.json()
    assert messages.empty()


def test_access_control(gateway):
    client, messages = gateway
    assert client.put(URL, auth=None, json=BODY).status_code == 401
    assert client.put(URL, auth=("writer", "wrong"), json=BODY).status_code == 401
    assert client.put(URL, auth=("reader", "test"), json=BODY).status_code == 403
    assert client.put("/v1/dhw/mode", json=BODY).status_code == 405
    assert messages.empty()


def test_one_binary_publish_and_cooldown(gateway):
    client, messages = gateway
    response = client.put(URL, json=BODY)
    assert response.status_code == 202, response.text
    result = response.json()
    assert result["status"] == "published" and result["transmitted"]
    assert result["equipment_confirmed"] is False
    pending = read_status(messages)
    assert pending["command_id"] == result["command_id"] and pending["status"] == "publishing"
    assert pending["transmitted"] is None and "username" not in pending
    message = messages.get(timeout=3)
    print(f"{message.topic} qos={message.qos} retain={message.retain} payload={message.payload.hex(' ')}")
    assert message.topic == TOPIC and message.qos == 0 and not message.retain
    assert 0 < message.properties.MessageExpiryInterval <= 5
    packet = FrameParser.parse(message.payload)
    assert packet and packet.crc_ok and packet.complete
    assert (packet.source, packet.destination) == ("8000ff", "200000")
    assert (packet.packet_type, packet.data_type, packet.packet_number) == (1, 3, result["packet_number"])
    assert packet.messages == (NasaMessage(0x4235, b"\x02\x21"),)
    assert read_status(messages) == result
    history = "/v1/commands/" + result["command_id"]
    assert client.get(history).json() == result
    assert client.get(history, auth=("reader", "test")).status_code == 404
    assert client.get(URL).json()["registers"][0]["value"] == 55
    cooldown = client.put(URL, json=BODY)
    assert cooldown.status_code == 429
    assert read_status(messages) == cooldown.json()
    with pytest.raises(queue.Empty):
        messages.get(timeout=0.3)
