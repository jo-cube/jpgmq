package example;

import io.github.jocube.jpgmq.*;
import java.time.Duration;
import static java.nio.charset.StandardCharsets.UTF_8;
import javax.sql.DataSource;

public final class Dispatch {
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
