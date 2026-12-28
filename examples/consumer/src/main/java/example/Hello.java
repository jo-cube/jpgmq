package example;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.jocube.jpgmq.*;
import java.time.Duration;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class Hello {
    public static void main(String[] args) throws Exception {
        var config = new HikariConfig();
        config.setJdbcUrl(System.getenv("JPGMQ_JDBC_URL"));
        config.setUsername(System.getenv("JPGMQ_DB_USER"));
        config.setPassword(System.getenv("JPGMQ_DB_PASSWORD"));
        config.setMaximumPoolSize(5);
        config.setConnectionTimeout(5000);
        config.addDataSourceProperty("connectTimeout", "5");
        config.addDataSourceProperty("socketTimeout", "35");
        config.addDataSourceProperty("options", "-c statement_timeout=30000");
        try (var pool = new HikariDataSource(config)) {
            Jpgmq.initialize(pool);
            var topic = Jpgmq.createTopic(pool, new TopicConfig("greetings", 1));
            try (var writer = new Publisher(pool)) {
                writer.publish(new PublishRecord(topic, "hello".getBytes(UTF_8)));
            }
            var printer = new ConsumerConfig("printer", o -> o.setAutoOffsetReset(AutoOffsetReset.EARLIEST));
            try (var reader = new Consumer(pool, printer)) {
                reader.subscribe(topic);
                var batch = reader.poll(Duration.ZERO);
                for (var record : batch) {
                    System.out.println("Received greeting at offset " + record.getOffset());
                }
                reader.commit(batch);
            }
        }
    }
}
