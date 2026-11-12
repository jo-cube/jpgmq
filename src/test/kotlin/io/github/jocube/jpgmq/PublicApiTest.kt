package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.net.URI
import java.nio.file.Path
import java.util.Locale
import javax.tools.Diagnostic
import javax.tools.DiagnosticCollector
import javax.tools.JavaFileObject
import javax.tools.SimpleJavaFileObject
import javax.tools.ToolProvider

class PublicApiTest {
    @TempDir
    lateinit var output: Path

    @Test
    fun `Java callers can initialize but cannot call the offset allocator even by its JVM name`() {
        val allocator = Jpgmq::class.java.declaredMethods.single { it.name.startsWith("reserveOffsets") && java.lang.reflect.Modifier.isPublic(it.modifiers) }
        val compiler = checkNotNull(ToolProvider.getSystemJavaCompiler())
        val classpath = listOf(Jpgmq::class.java, Unit::class.java).joinToString(File.pathSeparator) {
            Path.of(it.protectionDomain.codeSource.location.toURI()).toString()
        }
        val diagnostics = DiagnosticCollector<JavaFileObject>()
        compiler.getStandardFileManager(diagnostics, Locale.ROOT, Charsets.UTF_8).use { files ->
            fun compile(name: String, expression: String): Boolean {
                val code = "public class $name { void run(javax.sql.DataSource ds, java.sql.Connection connection) { $expression; } }"
                val source = object : SimpleJavaFileObject(URI.create("string:///$name.java"), JavaFileObject.Kind.SOURCE) {
                    override fun getCharContent(ignoreEncodingErrors: Boolean): CharSequence = code
                }
                return compiler.getTask(null, files, diagnostics,
                    listOf("-proc:none", "-classpath", classpath, "-d", output.toString()), null, listOf(source)).call()
            }
            assertTrue(compile("Allowed", "io.github.jocube.jpgmq.Jpgmq.INSTANCE.initialize(ds)"), diagnostics.diagnostics.toString())
            assertFalse(compile("Forbidden", "io.github.jocube.jpgmq.Jpgmq.INSTANCE.${allocator.name}(connection, java.util.Map.of())"))
            assertTrue(diagnostics.diagnostics.any {
                it.kind == Diagnostic.Kind.ERROR && it.getMessage(Locale.ROOT).contains(allocator.name)
            })
        }
        assertTrue(allocator.isSynthetic)
    }
}
