import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    kotlin("jvm") version "2.4.21"
    `java-library`
    `jvm-test-suite`
}

group = "jpgmq"
version = "0.1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(25)
    explicitApi()
    compilerOptions {
        jvmTarget = JvmTarget.JVM_25
        allWarningsAsErrors = true
    }
}

val flywayVersion = "13.12.1"
val telemetryVersion = "1.68.0"

dependencies {
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.flywaydb:flyway-core:$flywayVersion")
    implementation("org.slf4j:slf4j-api:2.0.20")
    implementation("io.opentelemetry:opentelemetry-api:$telemetryVersion")
    runtimeOnly("org.flywaydb:flyway-database-postgresql:$flywayVersion")
    runtimeOnly("org.postgresql:postgresql:42.7.14")
}

testing {
    suites {
        named<JvmTestSuite>("test") {
            useJUnitJupiter("6.1.3")
        }
        register<JvmTestSuite>("integrationTest") {
            useJUnitJupiter("6.1.3")
            dependencies {
                implementation(project())
                implementation("org.postgresql:postgresql:42.7.14")
                implementation("org.flywaydb:flyway-core:$flywayVersion")
                implementation("io.opentelemetry:opentelemetry-sdk-testing:$telemetryVersion")
            }
            targets.all {
                testTask.configure {
                    shouldRunAfter(tasks.test)
                    // Database state is external to Gradle's inputs.
                    outputs.upToDateWhen { false }
                    testLogging {
                        events("passed", "skipped", "failed")
                    }
                }
            }
        }
    }
}

kotlin.target.compilations.named("integrationTest") {
    associateWith(kotlin.target.compilations.getByName("main"))
}

tasks.check {
    dependsOn(testing.suites.named("integrationTest"))
}

val benchmark = sourceSets.create("benchmark") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}
val validationAgent = configurations.create("validationAgent") {
    isCanBeConsumed = false
    isTransitive = false
}
dependencies {
    add(validationAgent.name, "io.opentelemetry.javaagent:opentelemetry-javaagent:2.33.1")
}
configurations[benchmark.implementationConfigurationName].extendsFrom(configurations.implementation.get())
configurations[benchmark.runtimeOnlyConfigurationName].extendsFrom(configurations.runtimeOnly.get())
dependencies {
    add(benchmark.implementationConfigurationName, "org.postgresql:postgresql:42.7.14")
    add(benchmark.implementationConfigurationName, "io.opentelemetry:opentelemetry-sdk-testing:$telemetryVersion")
}

kotlin.target.compilations.named("benchmark") {
    associateWith(kotlin.target.compilations.getByName("main"))
}

tasks.register<JavaExec>("publishBenchmark") {
    group = "verification"
    description = "Runs the PostgreSQL-backed synchronous publishing baseline (seconds/trial, trials)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.PublishingBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("asyncPublishBenchmark") {
    group = "verification"
    description = "Compares bounded synchronous and asynchronous PostgreSQL publishing (records per writer)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.AsyncPublishingBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("telemetryBenchmark") {
    group = "verification"
    description = "Measures bounded PostgreSQL telemetry overhead without external exporters."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.TelemetryBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("agentValidation") {
    group = "verification"
    description = "Runs an isolated PostgreSQL application with a real OpenTelemetry agent."
    // Deliberately exclude the benchmark SDK/testing dependencies from this application.
    classpath = sourceSets.main.get().output + benchmark.output + configurations.runtimeClasspath.get()
    mainClass = "jpgmq.AgentValidation"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "256m"
    val mode = providers.gradleProperty("agentMode").getOrElse("sampled")
    require(mode in listOf("sampled", "unsampled", "disabled"))
    args(mode)
    doFirst { jvmArgs("-javaagent:${validationAgent.singleFile}") }
    systemProperty("otel.service.name", "jpgmq-validation")
    systemProperty("otel.traces.exporter", "logging-otlp")
    systemProperty("otel.metrics.exporter", "console")
    systemProperty("otel.logs.exporter", "none")
    systemProperty("otel.traces.sampler", if (mode == "unsampled") "always_off" else "always_on")
    systemProperty("otel.sdk.disabled", mode == "disabled")
    systemProperty("otel.instrumentation.jdbc.enabled", "false")
    systemProperty("otel.instrumentation.jdbc-datasource.enabled", "false")
    systemProperty("otel.instrumentation.kotlinx-coroutines.enabled", "true")
    systemProperty("otel.instrumentation.runtime-telemetry.enabled", "false")
}

tasks.register<JavaExec>("readBenchmark") {
    group = "verification"
    description = "Runs the PostgreSQL-backed sequential reading baseline (seconds/trial, trials)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.ReadingBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("windowBenchmark") {
    group = "verification"
    description = "Measures PostgreSQL window provisioning/activation and publishing before/after rotation (seconds, trials, rotations)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.StorageWindowBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("retentionBenchmark") {
    group = "verification"
    description = "Measures replay validation, floor publication, detach/drop, and retained-window I/O (seconds, trials)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.RetentionBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("compactionBenchmark") {
    group = "verification"
    description = "Measures bounded compaction, ordered replay, and concurrent appends (base keys, trials)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.CompactionBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}

tasks.register<JavaExec>("compactedReclamationBenchmark") {
    group = "verification"
    description = "Measures compacted-window storage reclamation, replay, and publishing during detach (seconds, trials)."
    classpath = benchmark.runtimeClasspath
    mainClass = "jpgmq.CompactedReclamationBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}
