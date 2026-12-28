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
    python3 -m unittest discover -s scripts -p 'test_*.py'
    project=${COMPOSE_PROJECT_NAME:-jpgmq-test}
    label="label=com.docker.compose.project=$project"
    for resource in "ps -aq" "volume ls -q" "network ls -q"; do
        existing=$(docker $resource --filter "$label")
        if [[ -n "$existing" ]]; then
            echo "Compose project $project is in use" >&2
            exit 1
        fi
    done
    offline=""
    pull=missing
    if [[ ${GRADLE_OFFLINE:-0} == 1 ]]; then
        offline=--offline
        pull=never
    fi
    trap 'docker compose -f compose.yaml down --volumes || exit 1' EXIT
    docker compose -f compose.yaml up -d --pull "$pull" --wait
    ./gradlew $offline clean build compileBenchmarkKotlin --no-build-cache --warning-mode=fail
    python3 scripts/validate-distribution.py --agent

postgres-up:
    docker compose -f compose.yaml up -d --wait

postgres-down:
    docker compose -f compose.yaml down --volumes
