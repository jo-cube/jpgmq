package example;

import io.github.jocube.jpgmq.*;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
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
}
