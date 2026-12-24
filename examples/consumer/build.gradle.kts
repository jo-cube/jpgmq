plugins {
    kotlin("jvm") version "2.4.21"
    application
}

repositories {
    providers.gradleProperty("jpgmqRepository").orNull?.let { local ->
        exclusiveContent {
            forRepository {
                maven {
                    url = uri(local)
                    metadataSources {
                        if (providers.gradleProperty("pomOnly").isPresent) {
                            mavenPom()
                            ignoreGradleMetadataRedirection()
                        } else {
                            gradleMetadata()
                        }
                    }
                }
            }
            filter { includeModule("io.github.jo-cube", "jpgmq") }
        }
    }
    mavenCentral()
}

dependencies {
    implementation("io.github.jo-cube:jpgmq:${providers.gradleProperty("jpgmqVersion").getOrElse("0.1.0-SNAPSHOT")}")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.slf4j:slf4j-api:2.0.20")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.20")
}

kotlin {
    jvmToolchain(25)
    compilerOptions { allWarningsAsErrors = true }
}

application { mainClass = "example.MainKt" }
tasks.run {
    maxHeapSize = "256m"
    jvmArgs("-XX:ActiveProcessorCount=2")
}
