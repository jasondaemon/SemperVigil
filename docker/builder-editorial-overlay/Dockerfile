ARG BASE_IMAGE
FROM ${BASE_IMAGE}

ARG SOURCE_REVISION
ARG BASE_WORKER_SHA256
COPY docker/builder-editorial-overlay/overlay.py /tmp/editorial-overlay.py
RUN printf '%s  %s\n' "$BASE_WORKER_SHA256" /app/src/sempervigil/worker.py | sha256sum -c - \
    && python /tmp/editorial-overlay.py /app/src/sempervigil/worker.py \
    && rm /tmp/editorial-overlay.py

LABEL org.opencontainers.image.revision="${SOURCE_REVISION}"
LABEL sempervigil.editorial.overlay="ten-feed-bullets-v1"
