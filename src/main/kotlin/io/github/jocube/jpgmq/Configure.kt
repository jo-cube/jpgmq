package io.github.jocube.jpgmq

/**
 * Kotlin receiver block or Java setter lambda. The constructor copies the options when the block returns.
 * Later changes have no effect. Invalid settings throw [IllegalArgumentException].
 */
public fun interface Configure<T> {
    /** Runs once on the constructor's thread. Any exception reaches that caller. */
    public fun T.configure()
}

internal fun <T> Configure<T>.options(target: T): T = target.apply { configure() }

private val validName = Regex("[A-Za-z0-9._-]{1,249}")

internal fun checkName(name: String, kind: String) {
    require(name.matches(validName) && name != "." && name != "..") {
        "$kind must use 1–249 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
    }
}
