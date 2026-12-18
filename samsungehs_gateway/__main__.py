"""Run a single gateway with a shared MQTT and API lifecycle."""

import logging
import os
from contextlib import asynccontextmanager, closing

import uvicorn
from fastapi import FastAPI

from .api import create_app
from .mqtt_client import MQTTClient
from .registers import RegisterStore


def main() -> None:
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    path = os.environ.get("STATE_DB", "registers.sqlite3")
    stale_seconds = int(os.environ.get("STATE_STALE_SECONDS", "300"))
    with closing(RegisterStore(path, stale_seconds)) as store:
        client = MQTTClient(store)

        @asynccontextmanager
        async def lifespan(app: FastAPI):
            client.start()
            try:
                yield
            finally:
                client.stop()

        app = create_app(
            store, os.environ.get("API_PASSWORD_FILE", "api.htpasswd"),
            connected=client.is_connected, publish=client.publish_target,
            on_status=client.publish_status, lifespan=lifespan,
        )
        uvicorn.run(app, host=os.environ.get("API_HOST", "127.0.0.1"),
                    port=int(os.environ.get("API_PORT", "8000")))


if __name__ == "__main__":
    main()
