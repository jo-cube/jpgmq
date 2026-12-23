package io.github.jocube.jpgmq;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

final class JavaDeliveryTest extends StorageFixture {
    @Test
    void useDefaultsAndCatchDeclaredFailures() throws SQLException, InterruptedException, TimeoutException {
        var pool = getSource();
        Topic topic;
        try (var c = pool.getConnection()) {
            c.setAutoCommit(false);
            topic = Jpgmq.createTopic(c, new TopicConfig("java", 1));
            c.commit();
        }
        try (var publisher = new Publisher(pool, new PublisherConfig(o -> o.setLinger(Duration.ZERO)));
             var consumer = new Consumer(pool, new ConsumerConfig("java", o -> o.setAutoOffsetReset(AutoOffsetReset.EARLIEST)))) {
            consumer.subscribe(topic);
            try {
                publisher.publish(new PublishRecord(topic, null));
            } catch (PublicationException failure) {
                fail(failure.getOutcome().name(), failure);
            }
            ConsumerBatch records;
            try {
                records = consumer.poll(Duration.ZERO);
            } catch (ExpiredMessagesException gap) {
                throw new AssertionError(gap);
            }
            assertEquals(1, records.size());
            try {
                consumer.commit(records, connection -> {
                    try (var statement = connection.createStatement()) {
                        statement.execute("CREATE TABLE effects (id int)");
                    }
                });
            } catch (SQLException failure) {
                fail(failure);
            }
            assertEquals("effects", scalar("SELECT 'effects'::regclass::text"));
            assertTrue(consumer.poll(Duration.ZERO).isEmpty());
        }
    }
}
