FROM docker.io/library/python:3.11.16-slim-bookworm@sha256:4b4c524dc3dce996864e030c7bd9c6b0e517597189fee48f48e05b499442444b
ARG SOURCE_REVISION
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
WORKDIR /app
COPY . /app
ENV PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
RUN apt-get update -o Acquire::Retries=3 \
 && apt-get install -y --no-install-recommends curl=7.88.1-10+deb12u15 \
 && rm -rf /var/lib/apt/lists/* \
 && python -m pip install pip==26.2.1 setuptools==79.0.1 wheel==0.46.3 \
 && python -m pip install --no-deps -r /app/retained-python.txt \
 && python -m pip install --no-deps --no-build-isolation -e . \
 && python -m pip check \
 && groupadd -g 1000 sv \
 && useradd -m -u 1000 -g 1000 sv \
 && mkdir -p /data /site /config \
 && chown -R 1000:1000 /data /site /config \
 && chmod -R a+rX /app
USER 1000:1000
CMD ["python", "-m", "sempervigil", "--help"]
