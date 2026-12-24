package io.github.jocube.jpgmq

/** Kotlin receiver block or Java setter lambda. The configuration takes an immutable snapshot. */
public fun interface Configure<T> {
    /** Runs once on the constructor's thread. Any exception reaches that caller. */
    public fun T.configure()
}

internal fun <T> Configure<T>.options(target: T): T = target.apply { configure() }
