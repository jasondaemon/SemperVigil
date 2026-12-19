FROM docker.io/hugomods/hugo:0.154.5@sha256:6e0ba22ac1d1a6c9637c336530bae8298e30fe950ce269c8748e448c6eafb4bf
ARG SOURCE_REVISION
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
WORKDIR /app
COPY . /app
RUN apk add --no-cache python3=3.12.16-r0 libexpat=2.11.0-r0 \
      py3-pip=25.1.1-r2 py3-setuptools=80.9.0-r2 rsync=3.5.2-r1 \
 && python3 -m venv /venv \
 && /venv/bin/pip install --no-cache-dir pip==26.2.1 setuptools==80.9.0 wheel==0.45.1 \
 && /venv/bin/pip install --no-cache-dir --no-deps -r /app/retained-python.txt \
 && /venv/bin/pip install --no-cache-dir --no-deps --no-build-isolation -e . \
 && /venv/bin/pip check \
 && chmod 0755 /app /app/tools /app/tools/ensure-dirs.sh
ENV PYTHONUNBUFFERED=1 VIRTUAL_ENV=/venv PATH="/venv/bin:$PATH"
CMD ["sempervigil-builder", "--once"]
