package dev.closerecon.service.concurrency;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.signoff.Action;
import dev.closerecon.core.signoff.Actor;
import dev.closerecon.core.signoff.Role;
import dev.closerecon.core.signoff.SignOffRefused;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.service.signoff.AuditChainVerifier;
import dev.closerecon.service.signoff.PostCloseExceptionService;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import dev.closerecon.service.TestDb;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.ingest.IngestStateService;
import dev.closerecon.service.reference.MatcherBuildInfo;
import dev.closerecon.service.reference.ReferenceSnapshots;
import dev.closerecon.service.runs.RunService;
import dev.closerecon.service.outbox.OutboxPublisher;
import dev.closerecon.service.signoff.CloseTransitionService;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "crw.scheduling.enabled=false"})
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, C7DeadlockRegressionTest.ClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class C7DeadlockRegressionTest {
    private static final LocalDate D1 = LocalDate.parse("2026-12-28");
    private static final LocalDate D2 = LocalDate.parse("2026-12-29");

    static final class MutableClock extends Clock {
        private volatile Instant now = Instant.parse("2026-12-29T23:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class ClockConfig {
        @Bean @Primary MutableClock testClock() { return new MutableClock(); }
    }

    @Autowired JdbcTemplate jdbc;
    @Autowired org.springframework.transaction.PlatformTransactionManager transactionManager;
    @Autowired ObjectMapper json;
    @Autowired Clock clock;
    @Autowired ReferenceSnapshots snapshots;
    @Autowired MatcherBuildInfo buildInfo;
    @Autowired IngestStateService ingest;
    @Autowired RunService runs;
    @Autowired CloseTransitionService transitions;
    @Autowired JdbcClient jdbcClient;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired AuditChainVerifier auditVerifier;
    @Autowired PostCloseExceptionService exceptions;
    @Autowired ExpectedSources expectedSources;
    @Autowired ObjectMapper objectMapper;

    @BeforeEach
    void reset() {
        TestDb.reset(jdbc, transactionManager);
        ((MutableClock) clock).now = Instant.parse("2026-12-29T23:00:00Z");
    }

    @Test
    void c7RunsIngestConsumerCutoffAndTransitionOnOppositeFundDateOrders() throws Exception {
        UUID equityD1 = seedClose("EQUITY_LS", D1, "1");
        UUID creditD2 = seedClose("CREDIT", D2, "2");
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            List<java.util.concurrent.Future<?>> work = new ArrayList<>();
            work.add(pool.submit(() -> runSequence(start, List.of(
                    new Work("EQUITY_LS", D1, equityD1), new Work("CREDIT", D2, creditD2)), 0)));
            work.add(pool.submit(() -> runSequence(start, List.of(
                    new Work("CREDIT", D2, creditD2), new Work("EQUITY_LS", D1, equityD1)), 1)));
            start.countDown();
            for (var future : work) future.get(300, TimeUnit.SECONDS);
        }
        Long deadlocks = jdbc.queryForObject("SELECT count(*) FROM ingest_issue WHERE code='C7_SQLSTATE_40P01'", Long.class);
        assertThat(deadlocks).isZero();
    }

    @Test
    void c6TwoPublisherInstancesPreservePerKeyOrderAndPublishEveryEventOnce() throws Exception {
        List<String> ids = new ArrayList<>();
        List<Map.Entry<String, String>> expectedOrder = new ArrayList<>();
        for (int index = 0; index < 200; index++) {
            String id = UUID.randomUUID().toString();
            String eventKey = index % 2 == 0 ? "FUND_A|R1|2026-12-28" : "FUND_B|R2B|2026-12-29";
            jdbc.update("INSERT INTO outbox(id,aggregate_type,aggregate_id,event_type,payload,event_key) "
                            + "VALUES (?,'TEST',?,'RunCreated',?::jsonb,?)", UUID.fromString(id), id,
                    "{\"event_id\":\"" + id + "\",\"schema_version\":1,\"event_type\":\"RunCreated\"}", eventKey);
            ids.add(id);
            expectedOrder.add(Map.entry(eventKey, id));
        }
        OutboxPublisher first = publisher();
        OutboxPublisher second = publisher();
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var one = pool.submit(() -> publishLoop(first, start));
            var two = pool.submit(() -> publishLoop(second, start));
            start.countDown();
            one.get(60, TimeUnit.SECONDS);
            two.get(60, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox WHERE aggregate_type='TEST' "
                + "AND published_at IS NOT NULL", Long.class)).isEqualTo(200);
        var properties = new java.util.Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "c6-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        java.util.Map<String, List<String>> actualOrder = new java.util.HashMap<>();
        java.util.Set<String> expectedIds = new java.util.HashSet<>(ids);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of("recon.events.v1"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            java.util.concurrent.atomic.AtomicInteger received = new java.util.concurrent.atomic.AtomicInteger();
            while (received.get() < 200 && System.nanoTime() < deadline) {
                var records = consumer.poll(java.time.Duration.ofMillis(200));
                records.forEach(record -> {
                    var header = record.headers().lastHeader("event_id");
                    assertThat(header).isNotNull();
                    String eventId = new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
                    if (expectedIds.contains(eventId)) {
                        received.incrementAndGet();
                        actualOrder.computeIfAbsent(record.key(), ignored -> new ArrayList<>()).add(eventId);
                    }
                });
            }
            assertThat(received.get()).isEqualTo(200);
        }
        java.util.Map<String, List<String>> expectedByKey = new java.util.LinkedHashMap<>();
        expectedOrder.forEach(entry -> expectedByKey.computeIfAbsent(entry.getKey(), ignored -> new ArrayList<>())
                .add(entry.getValue()));
        assertThat(actualOrder).isEqualTo(expectedByKey);
        assertThat(actualOrder.values().stream().mapToInt(List::size).sum()).isEqualTo(ids.size());
    }

    @Test
    void f1ApproveAndLockEventsPreserveTheirWriteOrderTwentyTimes() throws Exception {
        var properties = new java.util.Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "f1-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        int passed = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(List.of("recon.events.v1"));
            consumer.poll(java.time.Duration.ofMillis(200));
            for (int iteration = 0; iteration < 20; iteration++) {
                TestDb.reset(jdbc, transactionManager);
                ((MutableClock) clock).now = Instant.parse("2026-12-29T23:00:00Z");
                LocalDate date = LocalDate.parse("2027-04-01").plusDays(iteration);
                UUID close = seedOpenClose("EQUITY_LS", "R1", date, iteration + 1000);
                transitions.transition(close, 1, Action.PREPARE, "prepared", "\"0\"",
                        new Actor("prep", Role.PREPARER));
                transitions.transition(close, 1, Action.REVIEW, "reviewed", "\"1\"",
                        new Actor("review", Role.REVIEWER));
                transitions.transition(close, 1, Action.APPROVE, "approved", "\"2\"",
                        new Actor("approver", Role.APPROVER));
                String eventKey = "EQUITY_LS|R1|" + date;
                assertThat(publisher().publishOnce()).isEqualTo(4);
                assertThat(consumeTransitions(consumer, eventKey, 4)).containsExactly(
                        "OPEN->PREPARED", "PREPARED->REVIEWED", "REVIEWED->APPROVED", "APPROVED->LOCKED");
                passed++;
            }
        }
        assertThat(passed).isEqualTo(20);
    }

    private List<String> consumeTransitions(KafkaConsumer<String, String> consumer, String eventKey,
                                            int expectedCount) throws Exception {
        List<String> transitions = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (transitions.size() < expectedCount && System.nanoTime() < deadline) {
            var records = consumer.poll(java.time.Duration.ofMillis(200));
            for (var record : records) {
                if (!eventKey.equals(record.key())) continue;
                var payload = objectMapper.readTree(record.value());
                if (!"CloseTransitioned".equals(payload.path("event_type").asText())) continue;
                transitions.add(payload.path("from").asText() + "->" + payload.path("to").asText());
            }
        }
        return transitions;
    }

    @Test
    void c1ConcurrentApprovalsHaveOneWinnerAcrossTwentyClosings() throws Exception {
        for (int iteration = 0; iteration < 20; iteration++) {
            LocalDate date = LocalDate.parse("2027-01-04").plusDays(iteration);
            UUID close = seedOpenClose("EQUITY_LS", "R1", date, iteration + 100);
            transitions.transition(close, 1, Action.PREPARE, "prepared", "\"0\"",
                    new Actor("prep", Role.PREPARER));
            transitions.transition(close, 1, Action.REVIEW, "reviewed", "\"1\"",
                    new Actor("review", Role.REVIEWER));
            var outcomes = race(() -> transitions.transition(close, 1, Action.APPROVE, "approve", "\"2\"",
                            new Actor("approver-a", Role.APPROVER)),
                    () -> transitions.transition(close, 1, Action.APPROVE, "approve", "\"2\"",
                            new Actor("approver-b", Role.APPROVER)));
            assertThat(outcomes.stream().filter(RaceResult::success)).hasSize(1);
            assertThat(jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? AND version_no=1",
                    String.class, close)).isEqualTo("LOCKED");
            assertThat(auditVerifier.verify(close).get("valid")).isEqualTo(true);
        }
    }

    @Test
    void c2CorrectionAndApproveRaceNeverLocksAnUnexceptedNewerInput() throws Exception {
        int lockedBranch = 0;
        int staleBranch = 0;
        for (int iteration = 0; iteration < 20; iteration++) {
            int loop = iteration;
            LocalDate date = businessDate(LocalDate.parse("2027-02-01"), iteration);
            UUID close = seedOpenClose("EQUITY_LS", "R1", date, iteration + 200);
            transitions.transition(close, 1, Action.PREPARE, "prepared", "\"0\"",
                    new Actor("prep", Role.PREPARER));
            transitions.transition(close, 1, Action.REVIEW, "reviewed", "\"1\"",
                    new Actor("review", Role.REVIEWER));
            BatchFeed correction = correction("EQUITY_LS", date);
            var outcomes = race(() -> {
                        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                            ingest.acceptFeed("recon.internal.positions.v1", 0, loop, correction.feed);
                            ingest.acceptManifest(correction.manifest);
                        });
                        return null;
                    },
                    () -> transitions.transition(close, 1, Action.APPROVE, "approve", "\"2\"",
                            new Actor("approver", Role.APPROVER)));
            runs.consumePending();
            String latest = jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? "
                    + "ORDER BY version_no DESC LIMIT 1", String.class, close);
            if ("LOCKED".equals(latest)) {
                lockedBranch++;
                assertThat(jdbc.queryForObject("SELECT count(*) FROM post_close_exception WHERE origin_close_id=? "
                        + "AND kind='LATE_DATA' AND status='OPEN'", Long.class, close)).isEqualTo(1);
            } else {
                staleBranch++;
                assertThat(jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? AND version_no=1",
                        String.class, close)).isEqualTo("STALE");
                assertThat(latest).isEqualTo("OPEN");
                assertThat(outcomes.get(1).success()).isFalse();
            }
        }
        assertThat(lockedBranch + staleBranch).isEqualTo(20);
    }

    @Test
    void c3ConcurrentReopenCreatesOneVersionAcrossTwentyClosings() throws Exception {
        for (int iteration = 0; iteration < 20; iteration++) {
            LocalDate date = LocalDate.parse("2027-03-01").plusDays(iteration);
            UUID close = seedOpenClose("CREDIT", "R1", date, iteration + 300);
            transitions.transition(close, 1, Action.PREPARE, "prepared", "\"0\"",
                    new Actor("prep", Role.PREPARER));
            transitions.transition(close, 1, Action.REVIEW, "reviewed", "\"1\"",
                    new Actor("review", Role.REVIEWER));
            transitions.transition(close, 1, Action.APPROVE, "approved", "\"2\"",
                    new Actor("approver", Role.APPROVER));
            var outcomes = race(() -> transitions.reopen(close, "late data", "\"3\"",
                            new Actor("approver-a", Role.APPROVER)),
                    () -> transitions.reopen(close, "late data", "\"3\"",
                            new Actor("approver-b", Role.APPROVER)));
            assertThat(outcomes.stream().filter(RaceResult::success)).hasSize(1);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM close_version WHERE close_id=?", Long.class, close))
                    .isEqualTo(2);
        }
    }

    @Test
    void c4ConcurrentExceptionDispositionsHaveOneWinnerAcrossTwentyExceptions() throws Exception {
        for (int iteration = 0; iteration < 20; iteration++) {
            LocalDate date = businessDate(LocalDate.parse("2027-04-01"), iteration);
            UUID origin = seedOpenClose("GLOBAL_MACRO", "R2B", date, iteration + 400);
            transitions.transition(origin, 1, Action.PREPARE, "prepared", "\"0\"",
                    new Actor("prep", Role.PREPARER));
            transitions.transition(origin, 1, Action.REVIEW, "reviewed", "\"1\"",
                    new Actor("review", Role.REVIEWER));
            transitions.transition(origin, 1, Action.APPROVE, "approved", "\"2\"",
                    new Actor("approver", Role.APPROVER));
            UUID assigned = ensureClose("GLOBAL_MACRO", "R2B", date.plusDays(1));
            UUID exception = UUID.randomUUID();
            jdbc.update("INSERT INTO post_close_exception(id,close_id,origin_close_id,kind,status,version_no,batch_ids,details) "
                            + "VALUES (?,?,?,'LATE_DATA','OPEN',1,'[]'::jsonb,'{}'::jsonb)", exception, assigned, origin);
            jdbc.update("INSERT INTO exception_assignment(exception_id,close_id,reason) VALUES (?,?,?)",
                    exception, assigned, "LATE_DATA");
            var outcomes = race(() -> exceptions.dispose(exception, "ACCEPT_NEXT_DAY", "accepted", "\"0\"",
                            new Actor("approver-a", Role.APPROVER)),
                    () -> exceptions.dispose(exception, "ACCEPT_NEXT_DAY", "accepted", "\"0\"",
                            new Actor("approver-b", Role.APPROVER)));
            assertThat(outcomes.stream().filter(RaceResult::success)).hasSize(1);
            assertThat(jdbc.queryForObject("SELECT count(*) FROM carried_item WHERE exception_id=?", Long.class, exception))
                    .isEqualTo(1);
        }
    }

    @Test
    void c5TwoConsumersAndCutoffProduceOneRunForAFundDate() throws Exception {
        LocalDate date = LocalDate.parse("2027-05-03");
        UUID close = seedOpenClose("EQUITY_LS", "R1", date, 500);
        Map<String, String> sourceStates = new java.util.TreeMap<>();
        expectedSources.fund("EQUITY_LS").reconTypes().get("R1")
                .forEach(source -> sourceStates.put(source, "COMPLETE"));
        String emptyInputDigest = ContentHash.batch(List.of());
        UUID trigger = UUID.randomUUID();
        jdbc.update("INSERT INTO run_trigger(id,fund_id,recon_type,as_of_date,kind,input_digest,source_states) "
                        + "VALUES (?,?,?,?,'COMPLETE',?,?::jsonb)", trigger, "EQUITY_LS", "R1", date,
                emptyInputDigest, objectMapper.writeValueAsString(sourceStates));
        ((MutableClock) clock).now = Instant.parse("2027-05-04T23:00:00Z");

        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(3)) {
            var firstConsumer = pool.submit(() -> {
                start.await();
                return runs.consumePending();
            });
            var secondConsumer = pool.submit(() -> {
                start.await();
                return runs.consumePending();
            });
            var cutoff = pool.submit(() -> {
                start.await();
                ingest.evaluateCutoffs(1);
                return null;
            });
            start.countDown();
            firstConsumer.get(90, TimeUnit.SECONDS);
            secondConsumer.get(90, TimeUnit.SECONDS);
            cutoff.get(90, TimeUnit.SECONDS);
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM recon_run WHERE trigger_id=?", Long.class, trigger))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT consumed_at IS NOT NULL FROM run_trigger WHERE id=?",
                Boolean.class, trigger)).isTrue();
    }

    private OutboxPublisher publisher() {
        return new OutboxPublisher(jdbcClient, kafka, transactionManager, new SimpleMeterRegistry());
    }

    private LocalDate businessDate(LocalDate start, int iteration) {
        LocalDate date = start.plusDays(iteration * 4L);
        while (date.getDayOfWeek() == java.time.DayOfWeek.SATURDAY
                || date.getDayOfWeek() == java.time.DayOfWeek.SUNDAY) date = date.plusDays(1);
        return date;
    }

    private UUID seedOpenClose(String fund, String type, LocalDate date, int serial) {
        var refs = snapshots.current();
        String runId = String.format("%064x", serial);
        jdbc.update("INSERT INTO recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
                        + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,matcher_build_id,"
                        + "input_digest,git_commit) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                runId, fund, type, date, "COMPLETE", refs.get("SECURITY_XREF"), refs.get("FX"), refs.get("CALENDAR"),
                refs.get("EXPECTED_SOURCES"), refs.get("MATCH_RULES"), buildInfo.matcherBuildId(), "a".repeat(64),
                buildInfo.gitCommit());
        for (String source : expectedSources.fund(fund).reconTypes().get(type)) {
            jdbc.update("INSERT INTO batch_manifest(batch_id,source_id,fund_id,as_of_date,batch_seq,batch_kind,"
                            + "record_count,content_hash,schema_version,produced_at,status) "
                            + "VALUES (?,?,?,?,1,'BASE',0,?,1,?,'COMPLETE')",
                    UUID.randomUUID(), source, fund, date, "b".repeat(64),
                    OffsetDateTime.of(date, java.time.LocalTime.NOON, ZoneOffset.UTC));
        }
        UUID closeId = ensureClose(fund, type, date);
        jdbc.update("INSERT INTO close_version(id,close_id,version_no,run_id,status) VALUES (?,?,?,?,?)",
                UUID.randomUUID(), closeId, 1, runId, "OPEN");
        return closeId;
    }

    private UUID ensureClose(String fund, String type, LocalDate date) {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (?,?,?,?) "
                        + "ON CONFLICT(fund_id,recon_type,as_of_date) DO NOTHING", id, fund, type, date);
        return jdbc.queryForObject("SELECT id FROM close WHERE fund_id=? AND recon_type=? AND as_of_date=?",
                UUID.class, fund, type, date);
    }

    private BatchFeed correction(String fund, LocalDate date) {
        UUID batch = UUID.randomUUID();
        UUID message = UUID.randomUUID();
        var root = objectMapper.createObjectNode();
        root.put("schema_version", 1);
        root.put("message_id", message.toString());
        root.put("source_id", "INT_POS");
        root.put("record_type", "POSITION");
        root.put("fund_id", fund);
        root.put("as_of_date", date.toString());
        root.put("batch_id", batch.toString());
        root.put("action", "ADD");
        root.putNull("corrects");
        root.put("produced_at", date + "T12:00:00Z");
        var payload = objectMapper.createObjectNode();
        payload.put("account_id", "C2-" + date);
        payload.put("security_id", "ZZ0000000016");
        payload.put("currency", "USD");
        payload.put("quantity", 1);
        payload.put("price", 10);
        root.set("payload", payload);
        String feed = root.toString();
        String hash = ContentHash.batch(List.of(new ContentHash.MessageDigestRow(message.toString(),
                ContentHash.payload(CanonicalJson.canonicalize(payload)))));
        var manifest = objectMapper.createObjectNode();
        manifest.put("schema_version", 1);
        manifest.put("batch_id", batch.toString());
        manifest.put("source_id", "INT_POS");
        manifest.put("fund_id", fund);
        manifest.put("as_of_date", date.toString());
        manifest.put("batch_seq", 2);
        manifest.put("batch_kind", "CORRECTION");
        manifest.put("record_count", 1);
        manifest.put("content_hash", hash);
        manifest.put("produced_at", date + "T12:00:00Z");
        return new BatchFeed(feed, manifest.toString());
    }

    private List<RaceResult> race(Callable<?> first, Callable<?> second) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var one = pool.submit(() -> raceCall(start, first));
            var two = pool.submit(() -> raceCall(start, second));
            start.countDown();
            return List.of(one.get(90, TimeUnit.SECONDS), two.get(90, TimeUnit.SECONDS));
        }
    }

    private RaceResult raceCall(CountDownLatch start, Callable<?> operation) throws Exception {
        if (!start.await(30, TimeUnit.SECONDS)) throw new AssertionError("Concurrency test start latch timed out");
        try {
            operation.call();
            return new RaceResult(true, null);
        } catch (SignOffRefused | CloseTransitionService.EtagMismatchException | IllegalStateException expectedRaceLoss) {
            return new RaceResult(false, expectedRaceLoss);
        }
    }

    private void publishLoop(OutboxPublisher publisher, CountDownLatch start) {
        try {
            if (!start.await(30, TimeUnit.SECONDS)) throw new AssertionError("C6 start latch timed out");
            for (int attempt = 0; attempt < 5 && jdbc.queryForObject("SELECT count(*) FROM outbox "
                    + "WHERE aggregate_type='TEST' AND published_at IS NULL", Long.class) > 0; attempt++) {
                publisher.publishOnce();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void runSequence(CountDownLatch start, List<Work> order, int thread) {
        try {
            if (!start.await(30, TimeUnit.SECONDS)) throw new AssertionError("C7 start latch timed out");
            for (int iteration = 0; iteration < 50; iteration++) {
                List<Work> stepOrder = (iteration + thread) % 2 == 0 ? order : List.of(order.get(1), order.get(0));
                for (Work item : stepOrder) {
                    ingest.acceptFeed("recon.internal.positions.v1", thread, iteration,
                            feed(item.fund, item.date, UUID.randomUUID()));
                    try {
                        transitions.transition(item.closeId, 1, Action.PREPARE, "C7", "\"0\"",
                                new Actor("c7-preparer-" + thread, Role.PREPARER));
                    } catch (SignOffRefused expectedGuardRefusal) {
                        // Empty inputs intentionally stop PREPARE after it has acquired the date lock.
                    }
                }
                runs.consumePending();
                ingest.evaluateCutoffs(1);
            }
        } catch (Exception e) {
            Throwable cause = e;
            while (cause != null && !(cause instanceof org.postgresql.util.PSQLException)) cause = cause.getCause();
            if (cause instanceof org.postgresql.util.PSQLException pg && "40P01".equals(pg.getSQLState())) {
                throw new AssertionError("C7 reproduced PostgreSQL deadlock 40P01", e);
            }
            throw new AssertionError("C7 worker failed", e);
        }
    }

    private UUID seedClose(String fund, LocalDate date, String suffix) {
        var refs = snapshots.current();
        String runId = suffix.repeat(64);
        jdbc.update("INSERT INTO recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
                        + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,matcher_build_id,"
                        + "input_digest,git_commit) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                runId, fund, "R1", date, "COMPLETE", refs.get("SECURITY_XREF"), refs.get("FX"), refs.get("CALENDAR"),
                refs.get("EXPECTED_SOURCES"), refs.get("MATCH_RULES"), buildInfo.matcherBuildId(), "a".repeat(64),
                buildInfo.gitCommit());
        UUID closeId = UUID.randomUUID();
        jdbc.update("INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (?,?,?,?)", closeId, fund, "R1", date);
        jdbc.update("INSERT INTO close_version(id,close_id,version_no,run_id,status) VALUES (?,?,?,?,?)",
                UUID.randomUUID(), closeId, 1, runId, "OPEN");
        return closeId;
    }

    private String feed(String fund, LocalDate date, UUID messageId) throws Exception {
        var root = json.createObjectNode();
        root.put("schema_version", 1);
        root.put("message_id", messageId.toString());
        root.put("source_id", "INT_POS");
        root.put("record_type", "POSITION");
        root.put("fund_id", fund);
        root.put("as_of_date", date.toString());
        root.put("batch_id", UUID.randomUUID().toString());
        root.putNull("action");
        root.putNull("corrects");
        root.put("produced_at", date + "T12:00:00Z");
        var payload = json.createObjectNode();
        payload.put("account_id", "C7");
        payload.put("security_id", "ZZ0000000016");
        payload.put("currency", "USD");
        payload.put("quantity", 1);
        payload.put("price", 10);
        root.set("payload", payload);
        return json.writeValueAsString(root);
    }

    private record Work(String fund, LocalDate date, UUID closeId) {
    }

    private record BatchFeed(String feed, String manifest) {
    }

    private record RaceResult(boolean success, Throwable refusal) {
    }
}
