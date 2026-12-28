FROM python:3.15.2

WORKDIR /code

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock README.md ./

RUN uv sync --locked --no-install-project

COPY ./src /code/src
# Migrations: run by the `mqtt-migrate` compose service (alembic upgrade head)
# before the connector and relay start.
COPY alembic.ini ./
COPY ./alembic /code/alembic
RUN uv sync --locked

ENV PATH="/code/.venv/bin:$PATH"

# SQLite fallback location (SQLite won't create missing directories)
RUN mkdir -p /code/data

CMD ["python", "-m", "mqtt_connector.main"]
