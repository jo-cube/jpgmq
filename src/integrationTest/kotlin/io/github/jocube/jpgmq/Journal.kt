package io.github.jocube.jpgmq

import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.sql.Connection

/** Every message ever stored, copied by a trigger, also when its reply got lost. */
internal fun StorageFixture.journal(topics: List<Topic>) {
    db.execute("""
        CREATE TABLE history(t bigint,p int,n bigint,k bytea,v bytea,at timestamptz,h text,PRIMARY KEY(t,p,n));
        CREATE INDEX ON history(t,k,n);
        CREATE FUNCTION copy_input() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO history
            SELECT TG_ARGV[0]::bigint, NEW.partition_id, NEW.base_offset+i-1, k, v, NEW.appended_at, h
            FROM unnest(NEW.keys,NEW.vals,NEW.headers) WITH ORDINALITY r(k,v,h,i);
            RETURN NEW;
        END $$;
    """)
    for (t in topics) db.execute("""
        CREATE TRIGGER journal AFTER INSERT ON jpgmq.log_${t.id}
        FOR EACH ROW EXECUTE FUNCTION copy_input('${t.id}')
    """)
}

/** Rows take their time from the table clock instead of the server. */
internal fun StorageFixture.controlClock(topics: List<Topic>) {
    db.execute("""
        CREATE TABLE clock(at timestamptz);
        INSERT INTO clock VALUES (date_trunc('second',now())-interval '3 days');
        CREATE FUNCTION set_time() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.appended_at := (SELECT at FROM clock);
            RETURN NEW;
        END $$;
    """)
    for (t in topics) db.execute("CREATE TRIGGER clock BEFORE INSERT ON jpgmq.log_${t.id} FOR EACH ROW EXECUTE FUNCTION set_time()")
}

internal fun Connection.strings(sql: String): List<String?> = createStatement().use { s ->
    s.executeQuery(sql).use { r -> buildList { while (r.next()) add(r.getString(1)) } }
}

/** One message as a line. Times are microseconds since 1970. */
internal data class Line(val p: Int, val n: Long, val at: Long, val k: String?, val v: String?, val h: String?) {
    private fun text(hex: String?): String? {
        val bytes = java.util.HexFormat.of().parseHex(hex ?: return null)
        if (0 in bytes) return null
        return try { Charsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString() } catch (_: CharacterCodingException) { null }
    }
    override fun toString() = "$p/$n/$at/$k/$v/$h/${text(k)}/${text(v)}"
}

private const val MICROS = "(extract(epoch FROM %s)*1000000)::bigint"

/** The answer in its own order, with the text columns that [Line] derives independently. */
internal fun Connection.messages(call: String): List<String?> = strings("""
    SELECT concat(partition,'/',"offset",'/',${MICROS.format("time")},'/',coalesce(encode(key_bytes,'hex'),'null'),'/',
        coalesce(encode(value_bytes,'hex'),'null'),'/',coalesce(headers::text,'null'),'/',coalesce(key,'null'),'/',coalesce(value,'null'))
    FROM jpgmq.$call
""")

internal fun Connection.history(topic: Topic, where: String = "true"): List<Line> = createStatement().use { s ->
    s.executeQuery("""
        SELECT p,n,${MICROS.format("at")},encode(k,'hex'),encode(v,'hex'),h FROM history WHERE t=${topic.id} AND $where ORDER BY p,n
    """).use { r ->
        buildList { while (r.next()) add(Line(r.getInt(1), r.getLong(2), r.getLong(3), r.getString(4), r.getString(5), r.getString(6))) }
    }
}

internal fun timestamp(micros: Long) = "timestamptz 'epoch'+$micros*interval '1 microsecond'"
