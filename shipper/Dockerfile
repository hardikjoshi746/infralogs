FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv && uv sync --frozen --no-dev

COPY shipper/ ./shipper/
COPY shared/ ./shared/

# NOTE: This container runs as root (overridden by user: root in docker-compose.yml).
# Docker socket access requires root — the socket grants full Docker API access
# regardless of file permissions, so non-root provides no meaningful isolation here.
# Mitigation: use a Docker socket proxy (tecnativa/docker-socket-proxy) to allow
# only read-only container/log API calls if hardening is needed in production.
CMD ["uv", "run", "python", "-m", "shipper.main"]
