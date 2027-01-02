# balt loader image — Python 3.13 (the requires-python floor) + balt-etl[all].
# Entrypoint contract: ARCHITECTURE.md "Airflow on Kubernetes" — window bounds
# and config arrive as environment variables; your load.py (baked into a
# derivative image or mounted at /app/load.py) drives connector.extract and a
# writer. No Airflow inside; the container is plain Python.
FROM python:3.13-slim

WORKDIR /app

# Wheel-only dependency surface on manylinux, so slim needs no compilers.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir ".[all]"

# Non-root by default; override with --user or a root derivative if needed.
RUN useradd --create-home --uid 10001 balt
USER balt

ENTRYPOINT ["python", "/app/load.py"]
