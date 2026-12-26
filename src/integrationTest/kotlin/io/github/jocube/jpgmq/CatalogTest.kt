package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.lang.classfile.ClassFile
import java.lang.classfile.constantpool.StringEntry
import java.nio.file.Path

internal class CatalogTest : StorageFixture() {
    @Test fun `bind builtins at installation or in the catalog`() {
        val unsafe = db.query("""
            SELECT proname FROM pg_proc WHERE pronamespace='jpgmq'::regnamespace
            AND prosqlbody IS NULL AND NOT coalesce('search_path=pg_catalog, pg_temp'=ANY(proconfig),false)
        """).toMutableSet()
        val migration = javaClass.getResource("/jpgmq/db/migration/V1__initial_schema.sql")!!.readText()
        if ("SET LOCAL search_path = pg_catalog, pg_temp;" !in migration.substringBefore("CREATE")) unsafe.add("installation")

        // Inspect the compiled strings, including fragments and interpolation recipes.
        // Use this server's catalog, so new functions and new SQL are covered too.
        val routines = db.query("SELECT DISTINCT proname FROM pg_proc WHERE pronamespace='pg_catalog'::regnamespace").toSet()
        val calls = Regex("""(?<![.\w])(\w+)\s*\(""")
        val math = Regex("""[\w?)]\s*[%*/]\s*['?\w]""")
        val classes = Path.of(Jpgmq::class.java.protectionDomain.codeSource.location.toURI()).toFile()
        check(classes.isDirectory)
        for (file in classes.walk().filter { it.extension == "class" }) {
            val constants = ClassFile.of().parse(file.toPath()).constantPool()
            for (entry in constants.filterIsInstance<StringEntry>()) {
                val fragment = entry.stringValue().lowercase()
                // Kotlin emits JVM method descriptors and null checks such as substring(...).
                if ("(...)" in fragment || "ljava/" in fragment || "lio/" in fragment || fragment.startsWith("classpath:")) continue
                for (call in calls.findAll(fragment)) {
                    val name = call.groupValues[1]
                    if (name in routines) unsafe.add("${file.name}: $name")
                }
                // Require explicit resolution for arithmetic that can coerce its operands.
                if (math.containsMatchIn(fragment.replace("* from", ""))) unsafe.add(fragment.take(80))
            }
        }
        assertEquals(emptySet<String>(), unsafe)
    }
}
