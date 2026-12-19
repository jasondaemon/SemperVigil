# syntax=docker/dockerfile:1
FROM docker.io/library/python:3.11.16-slim-bookworm@sha256:4b4c524dc3dce996864e030c7bd9c6b0e517597189fee48f48e05b499442444b AS wheels
COPY docker/events-writer/requirements.lock /tmp/requirements.lock
RUN python -m pip download --index-url https://pypi.org/simple --only-binary=:all: \
    --require-hashes --no-cache-dir -r /tmp/requirements.lock -d /wheels

FROM docker.io/library/python:3.11.16-slim-bookworm@sha256:4b4c524dc3dce996864e030c7bd9c6b0e517597189fee48f48e05b499442444b
ARG SOURCE_REVISION
ARG LOCK_SHA256
LABEL org.opencontainers.image.revision=${SOURCE_REVISION} \
      net.jasondaemon.sempervigil.events-writer.lock-sha256=${LOCK_SHA256}
COPY docker/events-writer/requirements.lock /app/requirements.lock
RUN --network=none --mount=type=bind,from=wheels,source=/wheels,target=/wheels \
    printf '%s  %s\n' "$LOCK_SHA256" /app/requirements.lock | sha256sum -c - \
    && python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
       --require-hashes --no-cache-dir -r /app/requirements.lock \
    && python -m pip check
COPY src/sempervigil/ /app/src/sempervigil/
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 SV_EVENT_ATTENTION_ROLE=writer
USER 65532:65532
ENTRYPOINT ["python", "-m", "sempervigil.event_attention_mcp"]
