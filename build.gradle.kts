plugins {
    kotlin("jvm") version "2.4.0"
}

group = "io.jpgmq"
version = "0.1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
}

kotlin {
    jvmToolchain(25)
}

// ─── Integration Test Source Set ────────────────────────────────────────────

sourceSets {
    create("integrationTest") {
        compileClasspath += sourceSets.main.get().output
        runtimeClasspath += sourceSets.main.get().output
    }
}

val integrationTestImplementation by configurations.getting {
    extendsFrom(configurations.testImplementation.get())
}
val integrationTestRuntimeOnly by configurations.getting {
    extendsFrom(configurations.testRuntimeOnly.get())
}

// ─── Dependencies ───────────────────────────────────────────────────────────

val hikariVersion = "5.1.0"
val flywayVersion = "12.6.0"
val guavaVersion = "33.3.1-jre"
val slf4jVersion = "2.0.16"
val otelVersion = "1.38.0"
val coroutinesVersion = "1.11.0"
val postgresJdbcVersion = "42.7.4"

val junitVersion = "5.11.3"
val junitPlatformVersion = "1.11.3"
val mockkVersion = "1.14.11"
val logbackVersion = "1.5.12"

dependencies {
    // Core
    implementation("com.zaxxer:HikariCP:$hikariVersion")
    implementation("org.flywaydb:flyway-core:$flywayVersion")
    implementation("org.flywaydb:flyway-database-postgresql:$flywayVersion")
    implementation("com.google.guava:guava:$guavaVersion")
    implementation("org.slf4j:slf4j-api:$slf4jVersion")
    implementation("io.opentelemetry:opentelemetry-api:$otelVersion")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:$coroutinesVersion")
    implementation("org.postgresql:postgresql:$postgresJdbcVersion")

    // Test (unit)
    testImplementation("org.junit.jupiter:junit-jupiter:$junitVersion")
    testImplementation("io.mockk:mockk:$mockkVersion")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$coroutinesVersion")
    testImplementation("io.opentelemetry:opentelemetry-sdk-testing:$otelVersion")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:$junitPlatformVersion")
    testRuntimeOnly("ch.qos.logback:logback-classic:$logbackVersion")

    // Integration test
    integrationTestImplementation("org.junit.jupiter:junit-jupiter:$junitVersion")
    integrationTestImplementation("io.opentelemetry:opentelemetry-sdk-testing:$otelVersion")
    integrationTestRuntimeOnly("org.junit.platform:junit-platform-launcher:$junitPlatformVersion")
    integrationTestRuntimeOnly("ch.qos.logback:logback-classic:$logbackVersion")
}

// ─── Test Configuration ─────────────────────────────────────────────────────

tasks.test {
    useJUnitPlatform {
        excludeTags("integration")
    }
}

tasks.register<Test>("integrationTest") {
    description = "Runs integration tests against Docker Compose Postgres."
    group = "verification"
    testClassesDirs = sourceSets["integrationTest"].output.classesDirs
    classpath = sourceSets["integrationTest"].runtimeClasspath
    useJUnitPlatform {
        includeTags("integration")
    }
    shouldRunAfter(tasks.test)
    testLogging {
        showStandardStreams = true
    }
}

tasks.register("verify") {
    description = "Runs unit and Docker-backed integration tests."
    group = "verification"
    dependsOn(tasks.test, tasks.named("integrationTest"))
}

tasks.register("ci") {
    description = "Runs the full local verification suite."
    group = "verification"
    dependsOn(tasks.named("verify"))
}
