ARG POETRY_VERSION=2.4.1

FROM python:3.14-slim@sha256:38252129834048ebaf378a26f982717f92dc6328708291e8638eb3d9c5940e58

ARG POETRY_VERSION

ENV PYTHONUNBUFFERED=1 \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_IN_PROJECT=1 \
    POETRY_VIRTUALENVS_CREATE=1 \
    POETRY_CACHE_DIR=/tmp/poetry_cache \
    VIRTUAL_ENV=/app/.venv

ENV PATH="/app/.venv/bin:${PATH}"

RUN groupadd --system --gid 1000 appgroup && \
    useradd --system --uid 1000 --gid appgroup --create-home --home-dir /home/appuser appuser && \
    mkdir /app && chown appuser:appgroup /app

WORKDIR /app

COPY --chown=appuser:appgroup pyproject.toml poetry.lock README.md ./

USER appuser

ENV PATH="/home/appuser/.local/bin:${PATH}"
RUN pip install --user --no-cache-dir "poetry==${POETRY_VERSION}" && \
    poetry install --only main --no-root

COPY --chown=appuser:appgroup src ./src
COPY --chown=appuser:appgroup confi[g] ./config/

RUN poetry install --only main && \
    rm -rf "${POETRY_CACHE_DIR}"

CMD ["python"]
