"""Authenticated register views and DHW target requests."""

import logging
import re
import sqlite3
from collections.abc import Callable
from contextlib import asynccontextmanager, nullcontext
from html import escape
from pathlib import Path
from string import Template
from typing import Literal

import bcrypt
from fastapi import Depends, FastAPI, HTTPException, Query, Response
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .commands import DhwCommands, Publisher, TargetRequest, command_result
from .registers import RegisterStore

_LOGGER = logging.getLogger(__name__)
_HOME = Template(Path(__file__).with_name("homepage.html").read_text(encoding="utf-8"))
_PAGE_SIZE = 50
_DHW = {0x4065, 0x4066, 0x4235, 0x4237, 0x4263, 0x4264, 0x427C}
_HEATING = {0x4001, 0x4236, 0x4238, 0x4247, 0x4248, 0x42E9, 0x40C4, 0x8204}


def load_passwords(path: str) -> dict[str, bytes]:
    passwords = {}
    for line in Path(path).read_bytes().splitlines():
        if not line or line.startswith(b"#"):
            continue
        user, _, hashed = line.partition(b":")
        if not user.isascii() or not re.fullmatch(rb"\$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}", hashed):
            raise ValueError("Expected a bcrypt htpasswd entry")
        name = user.decode("ascii")
        if not name or name in passwords:
            raise ValueError("Invalid or duplicate bcrypt htpasswd entry")
        bcrypt.checkpw(b"", hashed)  # Reject invalid salts at startup.
        passwords[name] = hashed
    if not passwords:
        raise ValueError("API password file contains no users")
    return passwords


def create_app(
    store: RegisterStore, password_file: str, *, connected: Callable[[], bool] = lambda: False,
    publish: Publisher | None = None,
    on_status: Callable[[sqlite3.Row], None] | None = None, lifespan=None,
) -> FastAPI:
    passwords = load_passwords(password_file)
    fallback = next(iter(passwords.values()))
    commands = DhwCommands(store, connected, publish, on_status)

    def authenticate(response: Response, credentials: HTTPBasicCredentials = Depends(HTTPBasic())):
        response.headers["Cache-Control"] = "no-store"
        hashed = passwords.get(credentials.username)
        password = credentials.password.encode()
        if (
            not password or len(password) > 72
            or not bcrypt.checkpw(password, hashed or fallback)
            or hashed is None
        ):
            raise HTTPException(401, "Invalid credentials", headers={"WWW-Authenticate": "Basic"})
        return credentials.username

    def authorize(username: str = Depends(authenticate)) -> str:
        if not commands.enabled or username not in commands.users:
            raise HTTPException(403, "DHW target requests are disabled or not authorized")
        return username

    @asynccontextmanager
    async def managed_lifespan(app: FastAPI):
        async with lifespan(app) if lifespan else nullcontext():
            try:
                yield
            finally:
                commands.stop()

    app = FastAPI(openapi_url=None, dependencies=[Depends(authenticate)], lifespan=managed_lifespan)

    def snapshot(ids: set[int] | None = None) -> list[dict]:
        try:
            return store.snapshot(ids)
        except sqlite3.Error as exc:
            _LOGGER.exception("Cannot read register store")
            raise HTTPException(503, "Register store unavailable") from exc

    def read(resource: str, ids: set[int] | None = None) -> dict:
        registers = snapshot(ids)
        if not registers:
            raise HTTPException(404, f"No telemetry observed for {resource}")
        return {"registers": registers}

    @app.get("/", response_class=HTMLResponse)
    def homepage(
        tab: Literal["commands", "registers"] = "registers",
        page: int = Query(1, ge=1, le=2**31 - 1),
    ):
        if tab == "registers":
            rows = []
            for register in snapshot():
                source = escape(register["source"])
                address = escape(register["address"])
                if source != address:
                    source += f" <small>{address}</small>"
                value = escape(str(register["value"]))
                unit = escape(register.get("unit", ""))
                quality = register["quality"]
                seen = escape(register["last_seen"][:19].replace("T", " "))
                rows.append(
                    f'<tr><td>{source}</td><td><code>{escape(register["message_id"])}</code></td>'
                    f'<td><code>{escape(register["name"])}</code></td>'
                    f'<td><strong>{value}</strong> {unit}</td>'
                    f'<td><span class="{quality}">{quality}</span></td><td>{seen}</td></tr>'
                )
            return _HOME.substitute(
                tab=tab, title="Register Values",
                registers_current="page", commands_current="false",
                headings="<th>Source</th><th>ID</th><th>Register</th><th>Value</th>"
                         "<th>Quality</th><th>Last seen (UTC)</th>",
                rows="".join(rows) or '<tr><td colspan="6">No registers observed yet.</td></tr>',
                note="Latest observations at page load. Stale values are old or unconfirmed since restart.",
                links='<a href="/">Refresh values</a>',
            )

        try:
            entries = store.accepted_commands(_PAGE_SIZE + 1, (page - 1) * _PAGE_SIZE)
        except sqlite3.Error as exc:
            _LOGGER.exception("Cannot read command log")
            raise HTTPException(503, "Command store unavailable") from exc
        rows = []
        for entry in entries[:_PAGE_SIZE]:
            mode = "real" if entry["status"] == "published" else "simulated"
            verification = f' ({entry["verification"]})' if entry["verification"] else ""
            timestamp = escape(entry["created_at"][:19].replace("T", " "))
            rows.append(
                f'<tr><td>{timestamp}</td><td><span class="{mode}">{mode}</span>{escape(verification)}</td>'
                f'<td>{escape(entry["username"])}</td><td><code>/v1/{escape(entry["endpoint"])}</code></td>'
                f'<td>{entry["expected_value"]:g} °C</td><td><strong>{entry["requested_value"]:g} °C</strong></td></tr>'
            )
        if not rows:
            rows.append('<tr><td colspan="6">No accepted commands on this page.</td></tr>')
        links = []
        if page > 1:
            links.append(f'<a href="?tab=commands&amp;page={page - 1}">Newer</a>')
        if len(entries) > _PAGE_SIZE:
            links.append(f'<a href="?tab=commands&amp;page={page + 1}">Older</a>')
        return _HOME.substitute(
            tab=tab, title="Command Log",
            registers_current="false", commands_current="page",
            headings="<th>Date and time (UTC)</th><th>Mode</th><th>User</th><th>Endpoint</th>"
                     "<th>Expected</th><th>Requested</th>",
            rows="".join(rows), links=" ".join(links),
            note="Confirmed means the indoor unit reported the requested target after publication. "
                 "Simulated commands were not sent.",
        )

    @app.get("/v1/status")
    def status():
        return read("status")

    @app.get("/v1/dhw")
    def dhw():
        return read("domestic hot water", _DHW)

    @app.get("/v1/dhw/target")
    def dhw_target():
        return read("DHW target temperature", {0x4235})

    @app.put("/v1/dhw/target")
    def request_target(
        request: TargetRequest, response: Response, username: str = Depends(authorize),
    ):
        try:
            row = commands.record(username, request)
        except sqlite3.Error as exc:
            _LOGGER.exception("Cannot record DHW target request")
            raise HTTPException(503, "Command store unavailable") from exc
        response.status_code = row["http_status"]
        return command_result(row)

    @app.get("/v1/dhw/mode")
    def dhw_mode():
        return read("DHW mode", {0x4066})

    @app.get("/v1/heating")
    def heating():
        return read("heating", _HEATING)

    @app.get("/v1/heating/offset")
    def heating_offset():
        return read("heating offset", {0x4248})

    @app.get("/v1/commands/{command_id}")
    def command(command_id: str, username: str = Depends(authenticate)):
        try:
            row = store.command(username, command_id)
        except sqlite3.Error as exc:
            _LOGGER.exception("Cannot read command")
            raise HTTPException(503, "Command store unavailable") from exc
        if row is None:
            raise HTTPException(404, "No command found for this user")
        return command_result(row)

    return app
