package io.github.jocube.jpgmq

/** Kotlin receiver block or Java setter lambda. The configuration takes an immutable snapshot. */
public fun interface Configure<T> {
    public fun T.configure()
}

internal fun <T> Configure<T>.options(target: T): T = target.apply { configure() }
