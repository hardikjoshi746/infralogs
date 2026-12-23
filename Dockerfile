FROM python:3.12-slim

ARG SERVICE
ENV SERVICE=${SERVICE}

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv && uv sync --frozen --no-dev

COPY services/ ./services/
COPY shared/ ./shared/

RUN groupadd --system app && useradd --system --gid app --create-home app \
    && chown -R app:app /app

USER app

CMD uv run uvicorn services.${SERVICE}.main:app \
    --host 0.0.0.0 \
    --port 8000 \
    --no-server-header \
    --limit-concurrency 200 \
    --timeout-keep-alive 5 \
    --h11-max-incomplete-event-size 16384
