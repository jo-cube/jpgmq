package example;

import io.github.jocube.jpgmq.*;
import java.nio.charset.CharacterCodingException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class Forward {
    public static void forward(Consumer reader, Publisher publisher, Topic orders, Topic invoices,
                               AtomicBoolean stopping) throws SQLException, InterruptedException {
        reader.subscribe(orders);
        while (!stopping.get()) {
            try {
                var batch = reader.poll(Duration.ofSeconds(1));
                reader.commit(batch, db -> {
                    var bills = batch.stream().map(order -> {
                        var id = new String(Objects.requireNonNull(order.getValue()), UTF_8);
                        return new PublishRecord(invoices, order.getKey(), ("Invoice for " + id).getBytes(UTF_8));
                    }).toList();
                    publisher.publish(db, bills);
                });
            } catch (WakeupException wakeup) {
                continue;
            } catch (ExpiredMessagesException | DataLossException gap) {
                throw gap;
            } catch (SQLException error) {
                System.err.println(error);
                Thread.sleep(1000);
            }
        }
    }

    public static final class InvalidOrder extends RuntimeException {
        public InvalidOrder(String reason) { super(reason); }
        private InvalidOrder(String reason, Exception cause) { super(reason, cause); }
    }

    @FunctionalInterface
    public interface Handler {
        void handle(Connection db, ConsumerRecord record) throws SQLException, CharacterCodingException;
    }

    public static void putAside(Connection db, ConsumerRecord record, InvalidOrder bad) throws SQLException {
        try (var insert = db.prepareStatement("INSERT INTO rejected_orders VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING")) {
            insert.setLong(1, record.getTopic().getId());
            insert.setInt(2, record.getPartition());
            insert.setLong(3, record.getOffset());
            insert.setBytes(4, record.getKey());
            insert.setBytes(5, record.getValue());
            insert.setString(6, bad.getMessage());
            insert.executeUpdate();
        }
    }

    @FunctionalInterface
    public interface OrderHandler {
        void handle(Connection db, byte[] key, byte[] value) throws SQLException, CharacterCodingException;
    }

    public static void retryOrder(DataSource pool, long topicId, int partition, long offset, OrderHandler handler)
            throws SQLException, CharacterCodingException {
        try (var db = pool.getConnection()) {
            db.setAutoCommit(false);
            try (var delete = db.prepareStatement("""
                    DELETE FROM rejected_orders WHERE topic_id=? AND part=? AND source_offset=?
                    RETURNING key_bytes, value_bytes
                    """)) {
                delete.setLong(1, topicId);
                delete.setInt(2, partition);
                delete.setLong(3, offset);
                try (var row = delete.executeQuery()) {
                    if (row.next()) handler.handle(db, row.getBytes(1), row.getBytes(2));
                }
                db.commit();
            } catch (Throwable failure) {
                try { db.rollback(); } catch (Throwable rollback) { failure.addSuppressed(rollback); }
                throw failure;
            }
        }
    }

    private static boolean dataError(SQLException error) {
        var state = error.getSQLState();
        return state != null && (state.startsWith("22") || state.startsWith("23"));
    }

    public static void processOrders(Consumer reader, Topic orders, AtomicBoolean stopping, Handler handler)
            throws SQLException, InterruptedException {
        reader.subscribe(orders);
        boolean retry = false;
        while (!stopping.get()) {
            try {
                var batch = reader.poll(Duration.ofSeconds(1));
                if (batch.isEmpty()) continue;
                boolean useSavepoints = retry;
                reader.commit(batch, db -> {
                    for (var record : batch) {
                        var before = useSavepoints ? db.setSavepoint() : null;
                        try {
                            handler.handle(db, record);
                        } catch (InvalidOrder | NumberFormatException | CharacterCodingException | SQLException error) {
                            var bad = switch (error) {
                                case InvalidOrder order -> order;
                                case CharacterCodingException e -> new InvalidOrder("Invalid text", e);
                                case NumberFormatException e -> new InvalidOrder("Invalid number", e);
                                case PublicationException e when e.getCause() instanceof IllegalArgumentException ->
                                    new InvalidOrder("Invalid publication", e);
                                case SQLException e when dataError(e) -> new InvalidOrder("SQLSTATE " + e.getSQLState(), e);
                                case SQLException e -> throw e;
                                default -> throw new AssertionError(error);
                            };
                            if (before == null) throw bad;
                            try {
                                db.rollback(before);
                            } catch (Throwable rollback) {
                                rollback.addSuppressed(bad);
                                throw rollback;
                            }
                            putAside(db, record, bad);
                        }
                        if (before != null) db.releaseSavepoint(before);
                    }
                });
                retry = false;
            } catch (InvalidOrder bad) {
                if (retry) throw bad;
                retry = true;
            } catch (WakeupException wakeup) {
                continue;
            } catch (ExpiredMessagesException | DataLossException gap) {
                throw gap;
            } catch (SQLException error) {
                if (dataError(error)) throw error;
                System.err.println(error);
                Thread.sleep(1000);
            }
        }
    }
}
