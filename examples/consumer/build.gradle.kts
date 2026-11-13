plugins {
    kotlin("jvm") version "2.4.21"
    application
}

repositories {
    maven {
        url = uri(providers.gradleProperty("jpgmqRepository").getOrElse("../../build/local-maven"))
        content { includeModule("io.github.jo-cube", "jpgmq") }
        if (providers.gradleProperty("pomOnly").isPresent) {
            metadataSources {
                mavenPom()
                ignoreGradleMetadataRedirection()
            }
        }
    }
    mavenCentral()
}

dependencies {
    implementation("io.github.jo-cube:jpgmq:${providers.gradleProperty("jpgmqVersion").getOrElse("0.1.0-SNAPSHOT")}")
    implementation("com.zaxxer:HikariCP:7.1.0")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.20") // The application chooses its logging backend.
}

kotlin {
    jvmToolchain(25)
    compilerOptions { allWarningsAsErrors = true }
}

application { mainClass = "example.MainKt" }
tasks.run { maxHeapSize = "256m" }
