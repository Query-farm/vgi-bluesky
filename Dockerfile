# Copyright 2026 Query Farm LLC - https://query.farm
#
# Single image serving BOTH transports of the vgi-bluesky worker:
#   docker run -p 8000:8000 IMAGE   -> HTTP server on $PORT (default 8000; /health, VGI RPC)
#   docker run -i IMAGE stdio       -> stdio worker DuckDB spawns on-host
# Orchard hosts it with VGI_ORCHARD_HOSTED=1 (hosted mode is built into vgi-python);
# credentials always come from the caller's DuckDB secrets, never the environment.
# syntax=docker/dockerfile:1
FROM python:3.14-slim

ARG VERSION=0.0.0
ARG GIT_COMMIT=unknown
ARG SOURCE_URL=https://github.com/Query-farm/vgi-bluesky

LABEL org.opencontainers.image.title="vgi-bluesky" \
      org.opencontainers.image.description="A read-only VGI (Vector Gateway Interface) worker exposing Bluesky social data to DuckDB/SQL" \
      org.opencontainers.image.source="${SOURCE_URL}" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${GIT_COMMIT}" \
      org.opencontainers.image.licenses="MIT" \
      farm.query.vgi.transports='["http","stdio"]'

ENV HOME=/home/vgi \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PORT=8000

# The worker writes per-user state under $HOME (vgi-python keeps ~/.local/state/vgi, caches
# go to ~/.cache), so it runs as a user that owns a real home. /app stays root-owned.
RUN groupadd --system vgi \
    && useradd --system --gid vgi --create-home --home-dir /home/vgi --shell /usr/sbin/nologin vgi
WORKDIR /app

# The worker plus its `serve` extra (HTTP serving + the JWT verification hosted mode needs).
COPY pyproject.toml README.md LICENSE ./
COPY vgi_bluesky ./vgi_bluesky
RUN python -m pip install '.[serve]'

COPY --chmod=0755 docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

USER vgi
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import os,urllib.request;urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{os.environ.get(\"PORT\",\"8000\")}/health',method='HEAD'),timeout=2)"

ENTRYPOINT ["docker-entrypoint.sh"]
