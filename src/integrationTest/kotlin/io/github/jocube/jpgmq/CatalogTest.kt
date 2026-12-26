package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.lang.classfile.ClassFile
import java.lang.classfile.constantpool.StringEntry
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement

internal class CatalogTest : StorageFixture() {
    @Test fun `createTopic compares the schema owner and current user as names`() {
        // Check the actual operands before PostgreSQL coerces either side of the comparison.
        source.connection.use { c ->
            var comparison: String? = null
            val observed = object : Connection by c {
                override fun prepareStatement(sql: String): PreparedStatement {
                    if ("INSERT INTO jpgmq.topics" in sql) {
                        comparison = sql.substringBefore(" AS allowed").substringAfterLast("SELECT ").takeIf { " AS allowed" in sql }
                    }
                    return c.prepareStatement(sql)
                }
            }
            Jpgmq.createTopic(observed, TopicConfig("checked", 1))
            val predicate = checkNotNull(comparison) { "Missing schema owner comparison in createTopic" }
            val (owner, user) = predicate.split('=', limit = 2)
            assertEquals("name/name", scalar("""
                SELECT concat_ws('/', pg_typeof($owner), pg_typeof($user))
                FROM pg_namespace WHERE nspname='jpgmq'
            """), predicate)
        }
    }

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
            }
        }
        assertEquals(emptySet<String>(), unsafe)
    }
}
