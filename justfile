test:
    ./gradlew test --warning-mode=fail

check:
    ./gradlew build compileBenchmarkKotlin --warning-mode=fail

integration-test:
    ./gradlew integrationTest --warning-mode=fail

bench-quick:
    ./gradlew benchmark --args=quick --warning-mode=fail

publication-check:
    python3 scripts/validate-distribution.py

# Owns the disposable Compose lifecycle, including startup or validation failure.
verify:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml down --volumes' EXIT
    docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml up -d --wait
    ./gradlew build compileBenchmarkKotlin --warning-mode=fail
    python3 scripts/validate-distribution.py

postgres-up:
    docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml up -d --wait

postgres-down:
    docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml down --volumes
