FROM python:3.11-slim

WORKDIR /app

COPY dagctl/ ./dagctl/
COPY dagctl-sqlmesh/ ./dagctl-sqlmesh/
RUN pip install --no-cache-dir ./dagctl ./dagctl-sqlmesh

RUN groupadd -g 1000 dagctl && useradd -u 1000 -g dagctl -m dagctl
USER 1000

ENV DAGCTL_PROJECT_PATH=/app/project

ENTRYPOINT ["dagctl", "worker"]
