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

postgres-up:
    docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait

postgres-down:
    docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
