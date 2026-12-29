FROM python:3.11-slim

WORKDIR /app

# Build context is the repository root.
COPY pyproject.toml setup.py README.md LICENSE MANIFEST.in ./dagctl/
COPY src/ ./dagctl/src/
COPY sqlmesh/ ./dagctl-sqlmesh/
RUN pip install --no-cache-dir './dagctl[k8s]' ./dagctl-sqlmesh

RUN groupadd -g 1000 dagctl && useradd -u 1000 -g dagctl -m dagctl
USER 1000

ENV DAGCTL_PROJECT_PATH=/app/project
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["dagctl", "worker"]
