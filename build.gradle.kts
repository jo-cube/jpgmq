import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import java.security.MessageDigest
import java.util.HexFormat

plugins {
    kotlin("jvm") version "2.4.21"
    `java-library`
    `jvm-test-suite`
    `maven-publish`
    id("com.vanniktech.maven.publish.base") version "0.37.0"
    id("org.jetbrains.dokka") version "2.3.0"
}

group = "io.github.jo-cube"
version = providers.gradleProperty("releaseVersion").getOrElse("0.1.0-SNAPSHOT")
description = "Embedded Kotlin messaging backed by PostgreSQL"

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(25)
    explicitApi()
    @OptIn(org.jetbrains.kotlin.gradle.dsl.abi.ExperimentalAbiValidation::class)
    abiValidation()
    compilerOptions {
        jvmTarget = JvmTarget.JVM_25
        allWarningsAsErrors = true
    }
}

java {
    withSourcesJar()
    withJavadocJar()
}

tasks.named<Jar>("javadocJar") {
    from(tasks.named("dokkaGeneratePublicationHtml"))
}

dokka {
    dokkaGeneratorIsolation = ProcessIsolation {
        maxHeapSize = "512m"
        jvmArgs.add("-XX:ActiveProcessorCount=2")
    }
    dokkaSourceSets.configureEach { suppress = name != "main" }
    dokkaPublications.html {
        offlineMode = true
        failOnWarning = true
    }
}

tasks.withType<Jar>().configureEach {
    from("LICENSE") { into("META-INF") }
}

tasks.jar {
    // The version of the instrumentation scope in telemetry.
    manifest { attributes("Implementation-Version" to project.version) }
}

publishing {
    publications {
        create<MavenPublication>("mavenJava") {
            from(components["java"])
            pom {
                name = "jpgmq"
                description = project.description
                url = "https://github.com/jo-cube/jpgmq"
                licenses {
                    license {
                        name = "MIT License"
                        url = "https://opensource.org/license/mit"
                        distribution = "repo"
                    }
                }
                developers {
                    developer {
                        id = "jo-cube"
                        name = "Joshwin John Jose"
                        url = "https://github.com/jo-cube"
                    }
                }
                scm {
                    url = "https://github.com/jo-cube/jpgmq"
                    connection = "scm:git:https://github.com/jo-cube/jpgmq.git"
                    developerConnection = "scm:git:ssh://git@github.com/jo-cube/jpgmq.git"
                }
            }
        }
    }
}

val releaseArtifacts = mapOf(
    "jpgmq-$version.jar" to "libs/jpgmq-$version.jar",
    "jpgmq-$version-sources.jar" to "libs/jpgmq-$version-sources.jar",
    "jpgmq-$version-javadoc.jar" to "libs/jpgmq-$version-javadoc.jar",
    "jpgmq-$version.pom" to "publications/mavenJava/pom-default.xml",
    "jpgmq-$version.module" to "publications/mavenJava/module.json",
)

val verifyReleaseArtifacts = tasks.register("verifyReleaseArtifacts") {
    group = "verification"
    description = "Checks all publication bytes against the validated release checksums, without uploading."
    dependsOn("jar", "sourcesJar", "javadocJar", "generatePomFileForMavenJavaPublication", "generateMetadataFileForMavenJavaPublication")
    doLast {
        val manifest = providers.gradleProperty("releaseChecksums").orNull
            ?: error("Supply -PreleaseChecksums=<validated SHA256SUMS file>.")
        val actual = releaseArtifacts.toSortedMap().map { (name, path) ->
            val bytes = layout.buildDirectory.file(path).get().asFile.readBytes()
            "${HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))}  $name"
        }
        check(file(manifest).readLines() == actual) {
            "Publication differs from the validated release. Do not upload different bytes for the same version."
        }
    }
}

// Local release-shaped verification needs no credentials and configures no upload target.
if (providers.gradleProperty("publishRelease").orNull == "true") {
    require(providers.gradleProperty("releaseVersion").isPresent && !version.toString().contains("SNAPSHOT", ignoreCase = true)) {
        "Remote publication requires an explicit non-SNAPSHOT releaseVersion."
    }
    require(!providers.gradleProperty("releaseChecksums").orNull.isNullOrBlank()) {
        "Remote publication requires the validated releaseChecksums manifest."
    }
    listOf("mavenCentralUsername", "mavenCentralPassword", "signingInMemoryKey", "signingInMemoryKeyPassword").forEach { name ->
        require(!providers.gradleProperty(name).orNull.isNullOrBlank()) { "Remote publication requires $name." }
    }
    mavenPublishing {
        publishToMavenCentral()
        signAllPublications()
    }
    verifyReleaseArtifacts.configure {
        dependsOn("signMavenJavaPublication")
        doLast {
            releaseArtifacts.forEach { (name, path) ->
                check(layout.buildDirectory.file("$path.asc").get().asFile.length() > 0) {
                    "Missing signature for $name."
                }
            }
        }
    }
    // The plugin registers end-of-build upload work here. Check bytes and signatures first.
    tasks.named("prepareMavenCentralPublishing") { dependsOn(verifyReleaseArtifacts) }
}

val flywayVersion = "13.12.1"
val openTelemetryVersion = "1.68.0"

dependencies {
    api("io.opentelemetry:opentelemetry-api:$openTelemetryVersion")
    implementation("org.flywaydb:flyway-core:$flywayVersion")
    implementation("org.slf4j:slf4j-api:2.0.20")
    runtimeOnly("org.flywaydb:flyway-database-postgresql:$flywayVersion")
    implementation("org.postgresql:postgresql:42.7.14")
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
                implementation("com.zaxxer:HikariCP:7.1.0")
                implementation("io.opentelemetry:opentelemetry-sdk-testing:$openTelemetryVersion")
            }
            targets.all {
                testTask.configure {
                    shouldRunAfter(tasks.test)
                    // The build JVM sees only two processors under ActiveProcessorCount.
                    val processors = providers.environmentVariable("NUMBER_OF_PROCESSORS").orElse(
                        providers.exec { commandLine("getconf", "_NPROCESSORS_ONLN") }.standardOutput.asText
                    )
                    maxParallelForks = (processors.get().trim().toInt() / 2).coerceIn(1, 3)
                    providers.gradleProperty("consumerSeeds").orNull?.let { systemProperty("consumerSeeds", it) }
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

tasks.named<org.jetbrains.kotlin.gradle.tasks.KotlinCompile>("compileIntegrationTestKotlin") {
    source("examples/consumer/src/main/kotlin/example/PriceTable.kt")
}

tasks.check {
    dependsOn(testing.suites.named("integrationTest"))
}

tasks.withType<Test>().configureEach {
    minHeapSize = "64m"
    maxHeapSize = "512m"
    jvmArgs("-XX:ActiveProcessorCount=2")
    systemProperty("junit.jupiter.execution.parallel.enabled", "false")
}

val benchmark = sourceSets.create("benchmark") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}
// Use the same socket meter for integration contracts and distance measurements.
for (suite in listOf("integrationTest", "benchmark")) {
    kotlin.sourceSets.named(suite) { kotlin.srcDir("src/fixtures/kotlin") }
}
configurations[benchmark.implementationConfigurationName].extendsFrom(configurations.implementation.get())
configurations[benchmark.runtimeOnlyConfigurationName].extendsFrom(configurations.runtimeOnly.get())
dependencies {
    add(benchmark.implementationConfigurationName, "org.postgresql:postgresql:42.7.14")
    add(benchmark.implementationConfigurationName, "com.zaxxer:HikariCP:7.1.0")
}

kotlin.target.compilations.named("benchmark") {
    associateWith(kotlin.target.compilations.getByName("main"))
}

// The agent runs only against the installed standalone application.
val validationAgent = configurations.create("validationAgent") {
    isCanBeConsumed = false
    isTransitive = false
}
dependencies {
    add(validationAgent.name, "io.opentelemetry.javaagent:opentelemetry-javaagent:2.33.1")
}
tasks.register<Sync>("stageAgent") {
    from(validationAgent)
    into(layout.buildDirectory.dir("agent"))
}

tasks.register<JavaExec>("benchmark") {
    group = "verification"
    description = "Measures bounded PostgreSQL publishing profiles."
    classpath = benchmark.runtimeClasspath
    mainClass = "io.github.jocube.jpgmq.PublishingBenchmark"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    maxHeapSize = "512m"
}
