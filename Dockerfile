FROM python:3.12-slim 

ARG SERVICE
ENV SERVICE=${SERVICE}

WORKDIR /app 

COPY pyproject.toml uv.lock ./

RUN pip install --no-cache-dir uv && uv sync --frozen --no-dev 

COPY services/ ./services/

CMD uv run uvicorn services.${SERVICE}.main:app --host 0.0.0.0 --port 8000
