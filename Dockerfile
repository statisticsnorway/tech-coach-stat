ARG PYTHON_VERSION=3.14
ARG UV_VERSION=0.13.10
ARG POETRY_VERSION=2.2

# Update each tag and digest together when upgrading base images.
FROM ghcr.io/astral-sh/uv:${UV_VERSION}@sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f AS uv
FROM python:${PYTHON_VERSION}-slim@sha256:38252129834048ebaf378a26f982717f92dc6328708291e8638eb3d9c5940e58

ARG POETRY_VERSION

ENV PYTHONUNBUFFERED=1 \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_IN_PROJECT=1 \
    POETRY_VIRTUALENVS_CREATE=1 \
    POETRY_CACHE_DIR=/tmp/poetry_cache \
    VIRTUAL_ENV=/app/.venv

ENV PATH="/app/.venv/bin:${PATH}"

WORKDIR /app

# UV binary
COPY --from=uv /uv /usr/local/bin/uv

# Dependency files
COPY pyproject.toml ./
COPY *.lock ./
COPY README.md* ./

# Application code. The wildcard makes config/ optional.
COPY src ./src
COPY confi[g] ./config/

# Install dependencies
RUN if [ -f uv.lock ]; then \
        uv sync --frozen --no-dev; \
    elif [ -f poetry.lock ]; then \
        pip install --no-cache-dir "poetry>=${POETRY_VERSION}" && \
        poetry install --only main && \
        rm -rf "${POETRY_CACHE_DIR}"; \
    else \
        echo "Repository must contain either uv.lock or poetry.lock" >&2; \
        exit 1; \
    fi

CMD ["python"]
