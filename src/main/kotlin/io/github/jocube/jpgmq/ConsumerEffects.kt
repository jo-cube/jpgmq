package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.SQLException

/** Synchronous application work inside the consumer's acknowledgement transaction. */
public fun interface ConsumerEffects {
    /** Use this connection synchronously on the caller thread. Throw to roll back. Do not close, retain or commit it. */
    @Throws(SQLException::class)
    public fun apply(connection: Connection)
}
