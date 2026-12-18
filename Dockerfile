FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
# Optional: --build-arg PIP_INDEX_URL=<mirror> when PyPI isn't directly reachable
ARG PIP_INDEX_URL
RUN if [ -n "$PIP_INDEX_URL" ]; then export PIP_INDEX_URL; else unset PIP_INDEX_URL; fi; \
    pip install --no-cache-dir -r requirements.txt

COPY samsungehs_gateway/ samsungehs_gateway/

ENV MQTT_HOST=localhost \
    MQTT_PORT=1883 \
    MQTT_TOPIC_RAW=heatpump/raw \
    MQTT_TOPIC_DECODED=heatpump/decoded \
    LOG_LEVEL=INFO

EXPOSE 8000
CMD ["python", "-m", "samsungehs_gateway"]
