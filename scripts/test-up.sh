#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "Starting PostgreSQL 17 (port 5433)..."
docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" up -d

echo "Waiting for Postgres to be ready..."
for attempt in {1..60}; do
    if docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" exec -T postgres pg_isready -U jpgmq -d jpgmq_test > /dev/null 2>&1; then
        echo "PostgreSQL is ready on localhost:5433"
        exit 0
    fi
    sleep 1
done

echo "Postgres did not become ready within 60 seconds" >&2
docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" ps >&2
docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" logs postgres >&2
exit 1
