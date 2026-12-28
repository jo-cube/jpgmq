package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

class MigrationTest {
    @Test fun `V1 stays byte identical to alpha 2`() {
        val v1 = Path.of("src/main/resources/jpgmq/db/migration/V1__initial_schema.sql")
        assertEquals(
            "eca31de1ab282061c5e6ee56a6a25777b322b530c6b5ab5296d7fce818ec09be",
            MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(v1)).toHexString(),
            "Add V2, do not change V1.",
        )
    }

    @Test fun `initializers keep waiting for the migration lock`() {
        assertEquals(-1, Jpgmq.flyway().lockRetryCount)
    }

    @Test fun `migrations stay within ASCII so non-UTF8 servers can initialize`() {
        val dir = Path.of("src/main/resources/jpgmq/db/migration")
        val files = Files.list(dir).use { stream ->
            stream.filter { it.fileName.toString().endsWith(".sql") }.sorted().toList()
        }
        assertTrue(files.isNotEmpty(), "Expected SQL migrations in $dir")
        for (file in files) {
            val bytes = Files.readAllBytes(file)
            val bad = bytes.withIndex().firstOrNull { (_, b) -> b.toInt() and 0xFF > 127 }
            assertNull(bad) {
                val offset = bad!!.index
                val text = bytes.copyOfRange(0, offset).toString(Charsets.UTF_8)
                val line = text.count { it == '\n' } + 1
                val col = offset - text.lastIndexOf('\n')
                "Non-ASCII byte 0x%02x in %s at line %d, column %d".format(bad.value.toInt() and 0xFF, file.fileName, line, col)
            }
            val resource = "jpgmq/db/migration/${file.fileName}"
            val packaged = Jpgmq::class.java.classLoader.getResourceAsStream(resource)?.use { it.readAllBytes() }
            assertArrayEquals(bytes, packaged, "Packaged migration $resource differs from source")
        }
    }
}
