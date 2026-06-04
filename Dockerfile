# syntax=docker/dockerfile:1
FROM python:3.10-slim

# Bring in the uv binary from the official distroless image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

# Faster, hermetic installs: compile bytecode, copy (don't link) into the image
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# Install runtime dependencies first (cached layer) from the committed lock file.
# --no-dev excludes the dev/notebooks groups; --no-install-project defers the
# project itself so dependency installs aren't invalidated by source changes.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

# Copy source and install the project itself
COPY src/ src/
COPY scripts/ scripts/
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev

# Run inside the uv-managed virtualenv
ENV PATH="/app/.venv/bin:$PATH"

CMD ["python", "-m", "bixi_availability_prediction.data.ingest_station_status"]
