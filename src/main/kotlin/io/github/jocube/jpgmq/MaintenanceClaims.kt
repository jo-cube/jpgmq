package io.github.jocube.jpgmq

import java.sql.Connection
import java.time.Duration
import java.util.UUID

internal data class MaintenanceClaim(val topicId: Long, val owner: UUID, val generation: Long)
internal class MaintenanceOwnershipLost : IllegalStateException("Maintenance claim expired or was replaced.")
internal data class MaintenanceTopic(val topic: Topic, val partition: Int)

internal object MaintenanceClaims {
    fun catalog(connection: Connection, after: Long): List<MaintenanceTopic> = connection.prepareStatement("""
        SELECT t.id,t.name,t.partition_count,t.compacted,t.retention_millis,m.partition_cursor,t.compaction_lag_millis,t.tombstone_retention_millis
        FROM jpgmq.topics t JOIN jpgmq.maintenance_topics m ON m.topic_id=t.id
        WHERE t.id>? AND m.next_run<=clock_timestamp() AND (m.owner_id IS NULL OR m.lease_until<=clock_timestamp())
        ORDER BY t.id LIMIT 8
    """.trimIndent()).use { statement ->
        statement.setLong(1,after)
        statement.executeQuery().use { rows -> buildList {
            while(rows.next()) {
                val millis=rows.getLong(5); val retention=if(rows.wasNull())null else Duration.ofMillis(millis)
                val config = TopicConfig(
                    rows.getString(2), rows.getInt(3), rows.getBoolean(4), retention,
                    Duration.ofMillis(rows.getLong(7)),
                    (rows.getObject(8) as Long?)?.let(Duration::ofMillis),
                )
                add(MaintenanceTopic(Topic(rows.getLong(1), config), rows.getInt(6)))
            }
        } }
    }

    fun claim(connection: Connection, topicId: Long, owner: UUID): MaintenanceClaim? {
        require(!connection.autoCommit)
        connection.prepareStatement("SELECT topic_id FROM jpgmq.maintenance_topics WHERE topic_id=? FOR UPDATE SKIP LOCKED").use { statement ->
            statement.setLong(1,topicId)
            statement.executeQuery().use { if(!it.next())return null }
        }
        return connection.prepareStatement("""
            UPDATE jpgmq.maintenance_topics SET owner_id=?,generation=generation+1,lease_until=clock_timestamp()+interval '45 seconds'
            WHERE topic_id=? AND next_run<=clock_timestamp() AND (owner_id IS NULL OR lease_until<=clock_timestamp())
            RETURNING generation
        """.trimIndent()).use { statement ->
            statement.setObject(1,owner); statement.setLong(2,topicId)
            statement.executeQuery().use { if(it.next())MaintenanceClaim(topicId,owner,it.getLong(1)) else null }
        }
    }

    fun renew(connection: Connection, claim: MaintenanceClaim) {
        connection.prepareStatement("SELECT topic_id FROM jpgmq.maintenance_topics WHERE topic_id=? FOR UPDATE").use { statement ->
            statement.setLong(1,claim.topicId); statement.executeQuery().use { check(it.next()) }
        }
        connection.prepareStatement("""
            UPDATE jpgmq.maintenance_topics SET lease_until=clock_timestamp()+interval '45 seconds'
            WHERE topic_id=? AND owner_id=? AND generation=? AND lease_until>clock_timestamp()
        """.trimIndent()).use { statement ->
            bind(statement,claim)
            if(statement.executeUpdate()!=1)throw MaintenanceOwnershipLost()
        }
    }

    // Pins authoritative transactional changes. A fresh time check follows any lock wait.
    fun fence(connection: Connection, claim: MaintenanceClaim) {
        connection.prepareStatement("SELECT topic_id FROM jpgmq.maintenance_topics WHERE topic_id=? FOR SHARE").use { statement ->
            statement.setLong(1,claim.topicId); statement.executeQuery().use { check(it.next()) }
        }
        validate(connection,claim)
        connection.createStatement().use { it.execute("""
            SELECT set_config('transaction_timeout',CASE WHEN current_setting('transaction_timeout')::interval=interval '0'
                OR current_setting('transaction_timeout')::interval>interval '60 seconds' THEN '60s'
                ELSE current_setting('transaction_timeout') END,true)
        """.trimIndent()) }
    }

    fun validate(connection: Connection, claim: MaintenanceClaim) {
        connection.prepareStatement("""
            SELECT 1 FROM jpgmq.maintenance_topics WHERE topic_id=? AND owner_id=? AND generation=?
                AND lease_until>clock_timestamp()+interval '10 seconds'
        """.trimIndent()).use { statement ->
            bind(statement,claim)
            statement.executeQuery().use { if(!it.next())throw MaintenanceOwnershipLost() }
        }
    }

    fun finish(connection: Connection, claim: MaintenanceClaim, partition: Int, error: Throwable?, delayMillis: Long=5000, progress: Boolean=false) {
        connection.prepareStatement("SELECT topic_id FROM jpgmq.maintenance_topics WHERE topic_id=? FOR UPDATE").use { statement ->
            statement.setLong(1,claim.topicId); statement.executeQuery().use { check(it.next()) }
        }
        connection.prepareStatement("""
            UPDATE jpgmq.maintenance_topics SET owner_id=NULL,lease_until=NULL,partition_cursor=?,
                next_run=clock_timestamp()+CASE WHEN ? THEN least(60000,?*power(2,least(failures,4))) ELSE ? END*interval '1 millisecond',
                failures=CASE WHEN ? THEN least(failures::bigint+1,2147483647)::integer ELSE 0 END,last_error=?
            WHERE topic_id=? AND owner_id=? AND generation=? AND lease_until>clock_timestamp()
        """.trimIndent()).use { statement ->
            statement.setInt(1,partition); statement.setBoolean(2,error!=null); statement.setLong(3,delayMillis)
            statement.setLong(4,if(progress)minOf(delayMillis,100) else delayMillis)
            statement.setBoolean(5,error!=null)
            statement.setString(6,error?.let { "${it.javaClass.simpleName}: ${it.message}".take(4000) })
            bind(statement,claim,7)
            if(statement.executeUpdate()!=1)throw MaintenanceOwnershipLost()
        }
    }

    fun releaseOwner(connection: Connection, owner: UUID) {
        connection.prepareStatement("UPDATE jpgmq.maintenance_topics SET owner_id=NULL,lease_until=NULL WHERE owner_id=?").use { statement ->
            statement.setObject(1,owner); statement.executeUpdate()
        }
    }

    private fun bind(statement: java.sql.PreparedStatement, claim: MaintenanceClaim, start: Int=1) {
        statement.setLong(start,claim.topicId); statement.setObject(start+1,claim.owner); statement.setLong(start+2,claim.generation)
    }
}
