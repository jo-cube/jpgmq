package jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import javax.sql.DataSource

// Benchmark-only alternative. The production compactor still owns validation, locks,
// row-count checking, frontier/status publication and commit/rollback.
internal class BaseMutationExperiment(private val source: DataSource): DataSource by source {
    override fun getConnection(): Connection {
        val raw=source.connection
        return object : Connection by raw {
            override fun prepareStatement(sql: String): PreparedStatement {
                val text=sql.trimStart()
                if(text.startsWith("DELETE FROM jpgmq.compacted_")) {
                    val statement=raw.prepareStatement(sql)
                    return object : PreparedStatement by statement { override fun executeUpdate()=0 }
                }
                if(text.startsWith("INSERT INTO jpgmq.compacted_")) {
                    val table=Regex("INSERT INTO (jpgmq.compacted_[0-9]+)").find(text)!!.groupValues[1]
                    val from=text.substring(text.indexOf("FROM jpgmq.compaction_candidates c"))
                    return raw.prepareStatement("""
                        MERGE INTO $table b USING (
                            SELECT r.partition_id,r.record_offset,r.key,r.value,r.headers,r.appended_at $from
                        ) d ON b.partition_id=d.partition_id AND b.key_hash=sha256(d.key) AND b.key=d.key
                        WHEN MATCHED THEN UPDATE SET record_offset=d.record_offset,value=d.value,
                            headers=d.headers,appended_at=d.appended_at
                        WHEN NOT MATCHED THEN INSERT(partition_id,record_offset,key,value,headers,appended_at)
                            VALUES(d.partition_id,d.record_offset,d.key,d.value,d.headers,d.appended_at)
                    """.trimIndent())
                }
                return raw.prepareStatement(sql)
            }
        }
    }
}
