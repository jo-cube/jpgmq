package example;

import io.github.jocube.jpgmq.*;
import java.sql.SQLException;
import java.time.Duration;
import static java.nio.charset.StandardCharsets.UTF_8;
import javax.sql.DataSource;

public final class Dispatch {
    public static void createOrder(DataSource pool, Publisher publisher, Topic orders) throws SQLException {
        try (var db = pool.getConnection()) {
            db.setAutoCommit(false);
            try (var statement = db.createStatement()) {
                int inserted = statement.executeUpdate("INSERT INTO orders VALUES (1) ON CONFLICT (id) DO NOTHING");
                if (inserted == 1) {
                    publisher.publish(db, java.util.List.of(new PublishRecord(orders, "created".getBytes(UTF_8))));
                }
                db.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                try { db.rollback(); } catch (Throwable rollback) { failure.addSuppressed(rollback); }
                throw failure;
            }
        }
    }

    public static void ship(DataSource pool, Topic orders) throws Exception {
        var config = new ConsumerConfig("audit", o -> o.setAutoOffsetReset(AutoOffsetReset.EARLIEST));
        try (var publisher = new Publisher(pool); var reader = new Consumer(pool, config)) {
            publisher.publish(new PublishRecord(orders, "shipped".getBytes(UTF_8)));
            reader.subscribe(orders);
            while (true) {
                var batch = reader.poll(Duration.ofSeconds(1));
                if (batch.isEmpty()) break;
                for (var record : batch) {
                    System.out.println("Order update at offset " + record.getOffset());
                }
                reader.commit(batch);
            }
        }
    }
}
