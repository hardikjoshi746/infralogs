FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv && uv sync --frozen --no-dev

COPY detector/ ./detector/
COPY processor/ ./processor/
COPY shared/ ./shared/

RUN groupadd --system app && useradd --system --gid app --create-home app \
    && chown -R app:app /app

USER app

CMD ["uv", "run", "python", "-m", "detector.main"]