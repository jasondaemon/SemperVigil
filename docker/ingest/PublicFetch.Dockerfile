FROM docker.io/library/python:3.11.16-slim-bookworm@sha256:4b4c524dc3dce996864e030c7bd9c6b0e517597189fee48f48e05b499442444b

ARG SOURCE_REVISION
ARG FETCH_BASE_REVISION
ARG SV_UID=1000
ARG SV_GID=1000
LABEL org.opencontainers.image.revision=$SOURCE_REVISION \
      net.jasondaemon.sempervigil.fetch.base-revision=$FETCH_BASE_REVISION
ENV PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1

# Use signed December Bookworm package indexes and the incumbent curl version.
RUN rm -f /etc/apt/sources.list.d/debian.sources \
 && printf '%s\n' \
      'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261207T000000Z/ bookworm main' \
      'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261207T000000Z/ bookworm-updates main' \
      'deb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261207T000000Z/ bookworm-security main' \
      >/etc/apt/sources.list \
 && apt-get update -o Acquire::Retries=3 \
 && apt-get install -y --no-install-recommends 'curl=7.88.1-10+deb12u15' 'libcurl4=7.88.1-10+deb12u15' \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY docker/ingest/public-fetch-python.lock /tmp/public-fetch-python.lock
RUN python -m pip install --index-url https://pypi.org/simple --only-binary=:all: --require-hashes --force-reinstall -r /tmp/public-fetch-python.lock
COPY . /app
RUN python -m pip install --no-deps --no-build-isolation -e . \
 && python -m pip check \
 && groupadd -g "$SV_GID" sv \
 && useradd -m -u "$SV_UID" -g "$SV_GID" sv \
 && mkdir -p /data /site /config \
 && chown -R "$SV_UID:$SV_GID" /data /site /config \
 && chmod -R a+rX /app

USER $SV_UID:$SV_GID
CMD ["python", "-m", "sempervigil", "--help"]
