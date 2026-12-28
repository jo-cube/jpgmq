#!/usr/bin/env python3
"""Publish locally, inspect the distribution, and run an independent application twice."""
import hashlib
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
from tempfile import TemporaryDirectory
import xml.etree.ElementTree as ET
import zipfile

import agent
from fixture import database, root

if not __debug__:
    raise SystemExit("Verification needs Python assertions.")
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--version", default="0.1.0-SNAPSHOT")
mode = parser.add_mutually_exclusive_group()
mode.add_argument("--artifacts-only", action="store_true", help="Verify release files without starting the application.")
mode.add_argument("--rehearse", action="store_true", help="Also exercise offline signing and publication refusals.")
mode.add_argument("--agent", action="store_true", help="Also check the example under the Java agent.")
args = parser.parse_args()
if (args.rehearse or args.artifacts_only) and "SNAPSHOT" in args.version.upper():
    parser.error("Supply a release --version.")
version = args.version
if not re.fullmatch(r"[0-9A-Za-z][0-9A-Za-z._-]*", version):
    parser.error("Invalid Maven version.")
output = root / "build/distribution"
output.mkdir(parents=True, exist_ok=True)
repository = root / "build/local-maven"


def gradle(name, arguments, env=None):
    log = output / f"{name}.log"
    with log.open("w") as stream:
        flags = ["--offline"] if os.getenv("GRADLE_OFFLINE") == "1" else []
        subprocess.run(["./gradlew", *flags, *arguments, f"-PreleaseVersion={version}", "--warning-mode", "fail"], cwd=root,
                       env=env, stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=180)
    print(f"{name}: passed ({log.relative_to(root)})", flush=True)


tasks = ["publishToMavenLocal", f"-Dmaven.repo.local={repository}", "dependencies", "--configuration", "runtimeClasspath"]
if args.agent:
    tasks.append("stageAgent")
# Incremental Kotlin output can differ from a full compile. Compare two full
# compilations without deleting the test reports or the staged repository.
rebuild = ["--rerun-tasks", "--no-build-cache", "-Pkotlin.incremental=false"]
gradle("publish", [*tasks, *rebuild])
runtime = (output / "publish.log").read_text()
assert "FAILED" not in runtime
assert not any(module in runtime for module in ["opentelemetry-sdk", "opentelemetry-javaagent", "opentelemetry-exporter",
                                               "kotlinx-coroutines", "slf4j-simple", "logback", "HikariCP", "junit", "testcontainers"]), runtime
publication = repository / "io/github/jo-cube/jpgmq" / version
artifact = publication / f"jpgmq-{version}.jar"
sources = publication / f"jpgmq-{version}-sources.jar"
documentation = publication / f"jpgmq-{version}-javadoc.jar"
namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
pom = ET.parse(publication / f"jpgmq-{version}.pom").getroot()
assert pom.findtext("m:groupId", namespaces=namespace) == "io.github.jo-cube"
assert pom.findtext("m:artifactId", namespaces=namespace) == "jpgmq"
assert pom.findtext("m:version", namespaces=namespace) == version
assert pom.findtext("m:licenses/m:license/m:name", namespaces=namespace) == "MIT License"
assert pom.findtext("m:scm/m:url", namespaces=namespace) == "https://github.com/jo-cube/jpgmq"
dependencies = {
    "io.opentelemetry:opentelemetry-api": "compile", "org.jetbrains.kotlin:kotlin-stdlib": "compile",
    "org.flywaydb:flyway-core": "runtime", "org.flywaydb:flyway-database-postgresql": "runtime",
    "org.postgresql:postgresql": "runtime", "org.slf4j:slf4j-api": "runtime",
}
actual = [(d.findtext("m:groupId", namespaces=namespace) + ":" + d.findtext("m:artifactId", namespaces=namespace),
           d.findtext("m:scope", namespaces=namespace)) for d in pom.findall("m:dependencies/m:dependency", namespace)]
assert sorted(actual) == sorted(dependencies.items()), f"Unexpected POM dependencies: {actual}"
module = json.loads((publication / f"jpgmq-{version}.module").read_text())
assert {variant["name"] for variant in module["variants"]} >= {"apiElements", "runtimeElements", "sourcesElements", "javadocElements"}
for variant in module["variants"]:
    if variant["name"] in {"apiElements", "runtimeElements"}:
        assert variant["attributes"]["org.gradle.jvm.version"] == 25
        expected = sorted(name for name, scope in dependencies.items()
                          if scope == "compile" or variant["name"] == "runtimeElements")
        modules = sorted(d["group"] + ":" + d["module"] for d in variant["dependencies"])
        assert modules == expected, (variant["name"], modules)
migrations = list((root / "src/main/resources/jpgmq/db/migration").glob("*.sql"))
with zipfile.ZipFile(artifact) as jar:
    classes = [name for name in jar.namelist() if name.endswith(".class")]
    assert classes and all(name.startswith("io/github/jocube/jpgmq/") for name in classes), "Expected an unshaded library."
    assert all(struct.unpack(">H", jar.read(name)[6:8])[0] == 69 for name in classes)
    assert not any(any(word in name for word in ["Benchmark", "Experiment", "IntegrationTest"]) for name in classes)
    assert jar.read("META-INF/LICENSE") == (root / "LICENSE").read_bytes()
    assert [p.name for p in migrations] == ["V1__initial_schema.sql"]
    assert {name for name in jar.namelist() if name.endswith(".sql")} == {"jpgmq/db/migration/V1__initial_schema.sql"}
    for path in migrations:
        assert jar.read(f"jpgmq/db/migration/{path.name}") == path.read_bytes(), f"Changed migration {path.name}"
with zipfile.ZipFile(sources) as jar:
    kotlin_sources = list((root / "src/main/kotlin").rglob("*.kt"))
    assert {name for name in jar.namelist() if name.endswith(".kt")} == {
        p.relative_to(root / "src/main/kotlin").as_posix() for p in kotlin_sources
    }
    for path in kotlin_sources:
        assert jar.read(path.relative_to(root / "src/main/kotlin").as_posix()) == path.read_bytes()
    assert jar.read("META-INF/LICENSE") == (root / "LICENSE").read_bytes()

with zipfile.ZipFile(documentation) as jar:
    assert jar.read("META-INF/LICENSE") == (root / "LICENSE").read_bytes()
    assert "index.html" in jar.namelist()
    assert any("publisher" in name.lower() and name.endswith(".html") for name in jar.namelist())
    assert not any(any(part in name for part in ["/-compaction/", "/-delivery-benchmark/"]) for name in jar.namelist())

publication_files = [artifact, sources, documentation, publication / f"jpgmq-{version}.pom", publication / f"jpgmq-{version}.module"]
before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in publication_files}
gradle("rebuild", ["jar", "sourcesJar", "javadocJar", "generatePomFileForMavenJavaPublication",
                   "generateMetadataFileForMavenJavaPublication", *rebuild])
rebuilt = {}
for name, digest in before.items():
    if name.endswith((".pom", ".module")):
        rebuilt[name] = root / "build/publications/mavenJava" / ("pom-default.xml" if name.endswith(".pom") else "module.json")
    else:
        rebuilt[name] = root / "build/libs" / name
    assert hashlib.sha256(rebuilt[name].read_bytes()).hexdigest() == digest, f"Non-reproducible {name}"

release = output / "release"
if release.exists():
    shutil.rmtree(release)
release.mkdir()
for path in publication_files:
    shutil.copy2(path, release / path.name)
(release / "SHA256SUMS").write_text("".join(f"{before[name]}  {name}\n" for name in sorted(before)))
gradle("release-artifacts", ["verifyReleaseArtifacts", f"-PreleaseChecksums={release / 'SHA256SUMS'}"])

if args.artifacts_only:
    raise SystemExit(0)
if args.rehearse:
    from rehearse import sign_and_verify
    sign_and_verify(version, release, rebuilt)

# Resolve jpgmq exclusively from the five files retained for publication.
with TemporaryDirectory(dir=output) as local, database() as env:
    target = Path(local) / publication.relative_to(repository)
    target.mkdir(parents=True)
    for name, digest in before.items():
        shutil.copyfile(release / name, target / name)
        assert hashlib.sha256((target / name).read_bytes()).hexdigest() == digest
    example = ["-p", "examples/consumer", f"-PjpgmqRepository={local}", f"-PjpgmqVersion={version}"]
    gradle("seed", [*example, "installDist", "run", "--args=seed", "--rerun-tasks"], env)
    # Force both compilers to run again with only the POM for jpgmq.
    gradle("resume", [*example, "-PpomOnly", "run", "--args=resume", "--rerun-tasks"], env)

if args.agent:
    jar, = (root / "build/agent").glob("opentelemetry-javaagent-*.jar")
    reports = []
    for mode in ("sampled", "unsampled", "disabled"):
        result = agent.run(mode, version, jar)
        print(json.dumps(result), flush=True)
        reports.append(result)
    (output / "agent.json").write_text(json.dumps(reports, indent=2) + "\n")

summary = {"coordinates": f"io.github.jo-cube:jpgmq:{version}", "sha256": before,
           "production_classes": len(classes), "class_major": 69, "migrations": [p.name for p in sorted(migrations)],
           "dependency_scopes": dependencies, "identical_rebuild": True,
           "runtime_dependency_hygiene": "no SDK/exporter/agent/backend/pool/test framework",
           "independent_processes": ["seed: Gradle metadata", "resume: Maven POM only"],
           "fixture_cleanup": "database and ordinary owner removed"}
(output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
