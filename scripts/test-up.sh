#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "Starting PostgreSQL 17 (port 5433)..."
docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" up -d

echo "Waiting for Postgres to be ready..."
until docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" exec -T postgres pg_isready -U jpgmq -d jpgmq_test > /dev/null 2>&1; do
    sleep 1
done

echo "PostgreSQL is ready on localhost:5433"
