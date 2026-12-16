package dev.closerecon.service.outbox;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import io.micrometer.core.instrument.MeterRegistry;

@Component
public class OutboxPublisher {
    private static final String TOPIC = "recon.events.v1";
    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate transactions;
    private final MeterRegistry meters;

    public OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka,
                           PlatformTransactionManager transactionManager, MeterRegistry meters) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.transactions = new TransactionTemplate(transactionManager);
        this.meters = meters;
        meters.gauge("crw.outbox.pending", this, OutboxPublisher::pendingCount);
    }

    @Scheduled(fixedDelayString = "${crw.outbox.poll-ms:500}")
    public int publishOnce() {
        PublishResult result = transactions.execute(status -> publishBatch());
        if (result == null) return 0;
        if (result.failure != null) recordFailure(result.failure);
        if (result.published > 0) meters.counter("crw.outbox.published").increment(result.published);
        return result.published;
    }

    private PublishResult publishBatch() {
        boolean locked = jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended('outbox-publisher',0))")
                .query(Boolean.class).single();
        if (!locked) return new PublishResult(0, null);
        List<OutboxRow> rows = jdbc.sql("SELECT id,event_key,payload::text FROM outbox WHERE published_at IS NULL "
                        + "ORDER BY seq FOR UPDATE SKIP LOCKED LIMIT 100")
                .query((rs, row) -> new OutboxRow(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3)))
                .list();
        int published = 0;
        for (OutboxRow row : rows) {
            try {
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, row.eventKey, row.payload);
                record.headers().add("event_id", row.id.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                kafka.send(record).get(5, TimeUnit.SECONDS);
                jdbc.sql("UPDATE outbox SET published_at=:published WHERE id=:id AND published_at IS NULL")
                        .param("published", OffsetDateTime.now(ZoneOffset.UTC))
                        .param("id", row.id)
                        .update();
                published++;
            } catch (Exception e) {
                return new PublishResult(published, new Failure(row.id, e.toString()));
            }
        }
        return new PublishResult(published, null);
    }

    private void recordFailure(Failure failure) {
        transactions.executeWithoutResult(status -> jdbc.sql("UPDATE outbox SET attempts=attempts+1,last_error=:error "
                        + "WHERE id=:id AND published_at IS NULL")
                .param("error", failure.message)
                .param("id", failure.id)
                .update());
    }

    private double pendingCount() {
        Long count = jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Long.class).single();
        return count.doubleValue();
    }

    private record OutboxRow(UUID id, String eventKey, String payload) {
    }

    private record Failure(UUID id, String message) {
    }

    private record PublishResult(int published, Failure failure) {
    }
}
