#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "Stopping PostgreSQL..."
docker compose -f "$PROJECT_DIR/docker/docker-compose.yml" down -v

echo "PostgreSQL stopped and volumes removed."
