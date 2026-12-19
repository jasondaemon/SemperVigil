ARG BASE_IMAGE
FROM node:22-bookworm-slim AS dashboard
WORKDIR /build/admin-web
COPY admin-web/ ./
RUN npm ci && npm run build

FROM ${BASE_IMAGE}
ARG SOURCE_REVISION
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY src/ /app/src/
COPY --from=dashboard /build/admin-web/dist/ /app/admin-web/dist/
