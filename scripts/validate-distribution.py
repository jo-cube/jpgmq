#!/usr/bin/env python3
"""Publish locally, inspect the distribution, and run an independent application twice."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import uuid
import xml.etree.ElementTree as ET
import zipfile

root = Path(__file__).resolve().parents[1]
output = root / "build/distribution"
output.mkdir(parents=True, exist_ok=True)
repository = root / "build/local-maven"


def gradle(name, arguments, env=None):
    log = output / f"{name}.log"
    with log.open("w") as stream:
        subprocess.run(["./gradlew", *arguments, "--warning-mode", "fail"], cwd=root,
                       env=env, stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=180)
    print(f"{name}: passed ({log.relative_to(root)})", flush=True)


gradle("publish", ["publishToMavenLocal", f"-Dmaven.repo.local={repository}"])
gradle("runtime-dependencies", ["dependencies", "--configuration", "runtimeClasspath"])
runtime = (output / "runtime-dependencies.log").read_text()
assert "FAILED" not in runtime
assert not any(module in runtime for module in ["opentelemetry-sdk", "opentelemetry-javaagent", "opentelemetry-exporter",
                                               "slf4j-simple", "logback", "HikariCP", "junit", "testcontainers"]), runtime
publication = repository / "io/github/jo-cube/jpgmq/0.1.0-SNAPSHOT"
artifact = publication / "jpgmq-0.1.0-SNAPSHOT.jar"
sources = publication / "jpgmq-0.1.0-SNAPSHOT-sources.jar"
namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
pom = ET.parse(publication / "jpgmq-0.1.0-SNAPSHOT.pom").getroot()
assert pom.findtext("m:groupId", namespaces=namespace) == "io.github.jo-cube"
assert pom.findtext("m:artifactId", namespaces=namespace) == "jpgmq"
assert pom.findtext("m:licenses/m:license/m:name", namespaces=namespace) == "MIT License"
assert pom.findtext("m:scm/m:url", namespaces=namespace) == "https://github.com/jo-cube/jpgmq"
dependencies = {
    dependency.findtext("m:artifactId", namespaces=namespace): dependency.findtext("m:scope", namespaces=namespace)
    for dependency in pom.findall("m:dependencies/m:dependency", namespace)
}
assert dependencies == {
    "kotlinx-coroutines-core-jvm": "compile", "kotlin-stdlib": "compile",
    "flyway-core": "runtime", "flyway-database-postgresql": "runtime", "postgresql": "runtime",
    "slf4j-api": "runtime", "opentelemetry-api": "runtime",
}, dependencies
module = json.loads((publication / "jpgmq-0.1.0-SNAPSHOT.module").read_text())
for variant in module["variants"]:
    if variant["name"] in {"apiElements", "runtimeElements"}:
        assert variant["attributes"]["org.gradle.jvm.version"] == 25
migrations = list((root / "src/main/resources/jpgmq/db/migration").glob("*.sql"))
with zipfile.ZipFile(artifact) as jar:
    classes = [name for name in jar.namelist() if name.endswith(".class")]
    assert classes and all(name.startswith("io/github/jocube/jpgmq/") for name in classes), "Expected an unshaded library."
    assert all(struct.unpack(">H", jar.read(name)[6:8])[0] == 69 for name in classes)
    assert not any(any(word in name for word in ["Benchmark", "Experiment", "IntegrationTest", "AgentValidation"]) for name in classes)
    assert jar.read("META-INF/LICENSE") == (root / "LICENSE").read_bytes()
    assert [p.name for p in migrations] == ["V1__initial_schema.sql"]
    assert {name for name in jar.namelist() if name.endswith(".sql")} == {"jpgmq/db/migration/V1__initial_schema.sql"}
    for path in migrations:
        assert jar.read(f"jpgmq/db/migration/{path.name}") == path.read_bytes()
with zipfile.ZipFile(sources) as jar:
    kotlin_sources = list((root / "src/main/kotlin").rglob("*.kt"))
    assert {name for name in jar.namelist() if name.endswith(".kt")} == {
        p.relative_to(root / "src/main/kotlin").as_posix() for p in kotlin_sources
    }
    for path in kotlin_sources:
        assert jar.read(path.relative_to(root / "src/main/kotlin").as_posix()) == path.read_bytes()
    assert jar.read("META-INF/LICENSE") == (root / "LICENSE").read_bytes()

before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in [artifact, sources]}
gradle("rebuild", ["jar", "sourcesJar", "--rerun-tasks"])
for name, digest in before.items():
    assert hashlib.sha256((root / "build/libs" / name).read_bytes()).hexdigest() == digest, f"Non-reproducible {name}"

compose = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.benchmark.yaml"]


def sql(text):
    return subprocess.run([*compose, "exec", "-T", "postgres", "psql", "-X", "-U", "postgres", "-d", "postgres",
                           "-v", "ON_ERROR_STOP=1"], cwd=root, input=text, text=True,
                          capture_output=True, check=True, timeout=30).stdout


identity = "jpgmq_distribution_" + uuid.uuid4().hex
role_created = False
database_created = False
try:
    sql(f"CREATE ROLE {identity} LOGIN PASSWORD 'jpgmq-test';\n")
    role_created = True
    sql(f"CREATE DATABASE {identity} OWNER {identity} TEMPLATE template0;\n")
    database_created = True
    env = dict(os.environ, JPGMQ_JDBC_URL=f"jdbc:postgresql://127.0.0.1:{os.getenv('JPGMQ_TEST_PORT', '55432')}/{identity}",
               JPGMQ_DB_USER=identity, JPGMQ_DB_PASSWORD="jpgmq-test")
    gradle("seed", ["-p", "examples/consumer", "run", "--args=seed"], env)
    # New process, same database; POM-only resolution also checks Maven dependency scopes.
    gradle("resume", ["-p", "examples/consumer", "run", "--args=resume", "-PpomOnly"], env)
finally:
    if database_created:
        sql(f"DROP DATABASE {identity} WITH (FORCE);\n")
    if role_created:
        sql(f"DROP ROLE {identity};\n")

summary = {"coordinates": "io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT", "sha256": before,
           "production_classes": len(classes), "class_major": 69, "migrations": [p.name for p in sorted(migrations)],
           "dependency_scopes": dependencies, "identical_rebuild": True,
           "runtime_dependency_hygiene": "no SDK/exporter/agent/backend/pool/test framework",
           "independent_processes": ["seed: Gradle metadata", "resume: Maven POM only"],
           "fixture_cleanup": "database and ordinary owner removed"}
(output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
