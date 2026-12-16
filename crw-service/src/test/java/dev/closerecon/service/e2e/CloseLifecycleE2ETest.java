package dev.closerecon.service.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.ingest.IngestStateService;
import dev.closerecon.service.outbox.OutboxPublisher;
import dev.closerecon.service.reference.ReferenceSnapshots;
import dev.closerecon.service.runs.RunService;
import dev.closerecon.simulator.SimulatorApplication;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "crw.scheduling.enabled=true",
        "crw.ingest.cutoff-lookback-days=10",
        "crw.ingest.cutoff-poll=PT1H",
        "crw.runs.consume-delay-ms=3600000",
        "crw.outbox.poll-ms=3600000"
})
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, CloseLifecycleE2ETest.ClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class CloseLifecycleE2ETest {
    private static final LocalDate CORRECTION_DATE = LocalDate.parse("2026-12-24");
    private static final LocalDate LATE_DATE = LocalDate.parse("2026-12-23");
    private static final String LATE_FUND = "GLOBAL_MACRO";
    private static final String LATE_TYPE = "R2B";

    static final class MutableTestClock extends Clock {
        private volatile Instant now = Instant.parse("2026-12-01T12:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
        void set(Instant value) { now = value; }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class ClockConfig {
        @Bean @Primary MutableTestClock testClock() { return new MutableTestClock(); }
    }

    @Autowired MutableTestClock clock;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired IngestStateService ingest;
    @Autowired RunService runs;
    @Autowired OutboxPublisher outbox;
    @Autowired ReferenceSnapshots references;
    @Value("${local.server.port}") int port;

    @Test
    void simulatorFeedRunsThroughCloseLifecycleAuditAndOutbox() throws Exception {
        Scenario scenario = new SimulatorGenerator(Path.of("..", "config")).generate(42L);
        publish(scenario, "BASE");
        await(() -> scalar("SELECT count(*) FROM ingest_message") == scenario.records().size(),
                () -> "BASE ingest count expected=" + scenario.records().size() + " actual="
                        + scalar("SELECT count(*) FROM ingest_message"), 600);

        clock.set(Instant.parse("2026-12-29T23:00:00Z"));
        ingest.evaluateCutoffs(10);
        drainRuns();
        assertBaseBreaksMatchGroundTruth(scenario);

        long blocked = jdbc.queryForObject("SELECT count(*) FROM recon_run WHERE fund_id='CREDIT' "
                + "AND as_of_date='2026-12-28' AND status='BLOCKED_INCOMPLETE' AND recon_type IN ('R1','R3')", Long.class);
        assertThat(blocked).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM break_episode WHERE fund_id='CREDIT' "
                + "AND resolved_on='2026-12-28'", Long.class)).isZero();

        publish(scenario, "AFTER_CUTOFF");
        await(() -> jdbc.queryForObject("SELECT count(*) FROM ingest_message WHERE fund_id='CREDIT' "
                + "AND as_of_date='2026-12-28' AND source_id='PB_B'", Long.class) > 0);
        drainRuns();

        UUID correctionClose = closeId("EQUITY_LS", "R1", CORRECTION_DATE);
        int firstRunVersion = latestVersion(correctionClose);
        seedComments(correctionClose, firstRunVersion);
        transition(correctionClose, firstRunVersion, "PREPARE", "\"0\"", "preparer1", "test-preparer");
        transition(correctionClose, firstRunVersion, "REVIEW", "\"1\"", "reviewer1", "test-reviewer");

        String batch2 = batchId(scenario.correctionManifests(), 2);
        String batch3 = batchId(scenario.correctionManifests(), 3);
        SimulatorApplication.publishBatch(scenario, kafkaContainer.getBootstrapServers(), batch3, Integer.MAX_VALUE);
        JsonNode batch3Message = scenario.corrections().stream().map(this::read)
                .filter(row -> row.path("batch_id").asText().equals(batch3)).findFirst().orElseThrow();
        String x1 = batch3Message.path("corrects").asText();
        String partial = scenario.corrections().stream().map(this::read)
                .filter(row -> row.path("batch_id").asText().equals(batch2)
                        && row.path("message_id").asText().equals(x1)).findFirst().orElseThrow().toString();
        kafka.send("recon.internal.positions.v1", "EQUITY_LS|" + CORRECTION_DATE, partial).get(10, TimeUnit.SECONDS);
        await(() -> jdbc.queryForObject("SELECT count(*) FROM ingest_message WHERE message_id=CAST(? AS uuid)",
                Long.class, x1) == 1);

        HttpResponse<String> pendingApprove = transition(correctionClose, firstRunVersion, "APPROVE", "\"2\"",
                "approver1", "test-approver", false);
        assertThat(pendingApprove.statusCode()).isEqualTo(422);
        assertThat(read(pendingApprove.body()).path("refusal").asText()).isEqualTo("PENDING_INPUT");

        SimulatorApplication.publishBatch(scenario, kafkaContainer.getBootstrapServers(), batch2, Integer.MAX_VALUE);
        await(() -> jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM batch_manifest WHERE batch_id=CAST(? AS uuid) "
                + "AND status='COMPLETE')", Boolean.class, batch2));
        drainRuns();
        assertThat(jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? AND version_no=1",
                String.class, correctionClose)).isEqualTo("STALE");
        assertThat(jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? AND version_no=2",
                String.class, correctionClose)).isEqualTo("OPEN");
        HttpResponse<String> staleApprove = transition(correctionClose, 1, "APPROVE", "\"2\"",
                "approver1", "test-approver", false);
        assertThat(staleApprove.statusCode()).isEqualTo(409);
        assertThat(read(staleApprove.body()).path("refusal").asText()).isEqualTo("ILLEGAL_TRANSITION");
        seedComments(correctionClose, 2);
        transition(correctionClose, 2, "PREPARE", "\"0\"", "preparer1", "test-preparer");
        transition(correctionClose, 2, "REVIEW", "\"1\"", "reviewer1", "test-reviewer");
        transition(correctionClose, 2, "APPROVE", "\"2\"", "approver1", "test-approver");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM close_version_supersession WHERE close_id=?",
                Long.class, correctionClose)).isZero();

        UUID lateClose = closeId(LATE_FUND, LATE_TYPE, LATE_DATE);
        int lateVersion = latestVersion(lateClose);
        seedComments(lateClose, lateVersion);
        transition(lateClose, lateVersion, "PREPARE", "\"0\"", "preparer1", "test-preparer");
        transition(lateClose, lateVersion, "REVIEW", "\"1\"", "reviewer1", "test-reviewer");
        transition(lateClose, lateVersion, "APPROVE", "\"2\"", "approver1", "test-approver");
        var lockedRow = closeVersionRow(lateClose, 1);
        String lockedEtag = "\"" + lockedRow.path("version").asLong() + "\"";
        reopen(lateClose, lockedEtag);
        seedComments(lateClose, 2);
        transition(lateClose, 2, "PREPARE", "\"0\"", "preparer1", "test-preparer");
        transition(lateClose, 2, "REVIEW", "\"1\"", "reviewer1", "test-reviewer");
        transition(lateClose, 2, "APPROVE", "\"2\"", "approver1", "test-approver");
        String v2Snapshot = jdbc.queryForObject("SELECT to_jsonb(v)::text FROM close_version v "
                + "WHERE close_id=? AND version_no=2", String.class, lateClose);

        publish(scenario, "LATE");
        await(() -> jdbc.queryForObject("SELECT count(*) FROM ingest_message WHERE fund_id=? AND as_of_date=? "
                + "AND source_id='CUST_B' AND late", Long.class, LATE_FUND, LATE_DATE) > 0);
        drainRuns();
        UUID exceptionId = jdbc.queryForObject("SELECT id FROM post_close_exception WHERE origin_close_id=? "
                + "AND kind='LATE_DATA' AND status='OPEN'", UUID.class, lateClose);
        assertThat(exceptionId).isNotNull();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM exception_assignment WHERE exception_id=?", Long.class,
                exceptionId)).isEqualTo(1);

        var latestLocked = closeVersionRow(lateClose, 2);
        reopen(lateClose, "\"" + latestLocked.path("version").asLong() + "\"");
        assertThat(jdbc.queryForObject("SELECT status FROM post_close_exception WHERE id=?", String.class,
                exceptionId)).isEqualTo("REOPEN_PENDING");
        seedComments(lateClose, 3);
        transition(lateClose, 3, "PREPARE", "\"0\"", "preparer1", "test-preparer");
        transition(lateClose, 3, "REVIEW", "\"1\"", "reviewer1", "test-reviewer");
        transition(lateClose, 3, "APPROVE", "\"2\"", "approver1", "test-approver");
        assertThat(jdbc.queryForObject("SELECT to_jsonb(v)::text FROM close_version v "
                + "WHERE close_id=? AND version_no=2", String.class, lateClose)).isEqualTo(v2Snapshot);
        assertThat(jdbc.queryForObject("SELECT from_version||'->'||to_version FROM close_version_supersession "
                + "WHERE close_id=? AND to_version=3", String.class, lateClose)).isEqualTo("2->3");
        assertThat(jdbc.queryForObject("SELECT status FROM post_close_exception WHERE id=?", String.class,
                exceptionId)).isEqualTo("RESOLVED_BY_REOPEN");

        assertThat(read(get("/api/v1/closes/" + correctionClose + "/audit/verify", "preparer1", "test-preparer").body())
                .path("valid").asBoolean()).isTrue();
        assertThat(read(get("/api/v1/closes/" + lateClose + "/audit/verify", "preparer1", "test-preparer").body())
                .path("valid").asBoolean()).isTrue();
        drainOutbox();
        assertPublishedEventIdsOnce();
        HttpResponse<String> report = get("/api/v1/reports/break-ageing?fundId=" + LATE_FUND
                + "&asOfDate=" + LATE_DATE + "&reconType=" + LATE_TYPE, "preparer1", "test-preparer", "text/csv");
        assertThat(report.statusCode()).isEqualTo(200);
        assertThat(report.body()).startsWith("fundId,reconType,asOfDate,type,");
    }

    private void publish(Scenario scenario, String phase) throws Exception {
        SimulatorApplication.publish(scenario, kafkaContainer.getBootstrapServers(), phase);
    }

    private void drainRuns() {
        for (int attempt = 0; attempt < 20; attempt++) {
            runs.consumePending();
            if (scalar("SELECT count(*) FROM run_trigger WHERE consumed_at IS NULL") == 0) return;
        }
        assertThat(scalar("SELECT count(*) FROM run_trigger WHERE consumed_at IS NULL")).isZero();
    }

    private void assertBaseBreaksMatchGroundTruth(Scenario scenario) throws Exception {
        List<String> failures = new ArrayList<>();
        List<Map<String, Object>> effectiveRuns = jdbc.query("SELECT id,fund_id,recon_type,as_of_date FROM recon_run "
                        + "WHERE status='COMPLETE' ORDER BY fund_id,recon_type,as_of_date,id",
                (rs, row) -> Map.of("id", rs.getString(1), "fund", rs.getString(2), "type", rs.getString(3),
                        "date", rs.getDate(4).toLocalDate()));
        for (Map<String, Object> run : effectiveRuns) {
            Set<String> expected = new HashSet<>();
            for (String line : scenario.groundTruth().subList(1, scenario.groundTruth().size())) {
                String[] fields = line.split(",", -1);
                if (fields[0].equals(run.get("fund")) && fields[1].equals(run.get("date").toString())
                        && fields[2].equals("BASE") && fields[3].equals(run.get("type"))
                        && fields[4].equals("BREAK")) {
                    expected.add(fields[6] + "|" + fields[9] + "|" + fields[10]);
                }
            }
            Set<String> actual = new HashSet<>(jdbc.query("SELECT reason_code,internal_ids::text,external_ids::text "
                            + "FROM break WHERE run_id=?", (rs, row) -> rs.getString(1) + "|"
                            + joinJson(rs.getString(2)) + "|" + joinJson(rs.getString(3)), run.get("id")));
            if (!actual.equals(expected)) failures.add(run.get("fund") + "/" + run.get("date") + "/"
                    + run.get("type") + " expected=" + expected.size() + " actual=" + actual.size());
        }
        assertThat(failures).as("base run breaks match simulator reason codes and IDs").isEmpty();
    }

    private String joinJson(String raw) {
        try {
            List<String> values = new ArrayList<>();
            json.readTree(raw).forEach(value -> values.add(value.asText()));
            return String.join("|", values);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private String batchId(List<String> manifests, int sequence) throws Exception {
        return manifests.stream().map(this::read).filter(row -> row.path("batch_seq").asInt() == sequence)
                .findFirst().orElseThrow().path("batch_id").asText();
    }

    private void seedComments(UUID closeId, int version) {
        String runId = jdbc.queryForObject("SELECT run_id FROM close_version WHERE close_id=? AND version_no=?",
                String.class, closeId, version);
        LocalDate date = jdbc.queryForObject("SELECT as_of_date FROM close WHERE id=?", LocalDate.class, closeId);
        List<String> keys = jdbc.query("SELECT DISTINCT break_key FROM break WHERE run_id=?",
                (rs, row) -> rs.getString(1), runId);
        for (String key : keys) jdbc.update("INSERT INTO commentary(id,break_key,as_of_date,actor,comment) "
                + "SELECT ?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM commentary WHERE break_key=? AND as_of_date=?)",
                UUID.randomUUID(), key, date, "e2e-reviewer", "reviewed in e2e", key, date);
    }

    private UUID closeId(String fund, String type, LocalDate date) {
        return jdbc.queryForObject("SELECT id FROM close WHERE fund_id=? AND recon_type=? AND as_of_date=?",
                UUID.class, fund, type, date);
    }

    private int latestVersion(UUID closeId) {
        return jdbc.queryForObject("SELECT max(version_no) FROM close_version WHERE close_id=?", Integer.class, closeId);
    }

    private JsonNode closeVersionRow(UUID closeId, int number) {
        try {
            return read(jdbc.queryForObject("SELECT to_jsonb(v)::text FROM close_version v "
                    + "WHERE close_id=? AND version_no=?", String.class, closeId, number));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private HttpResponse<String> transition(UUID id, int versionNo, String action, String etag,
                                            String user, String password) throws Exception {
        return transition(id, versionNo, action, etag, user, password, true);
    }

    private HttpResponse<String> transition(UUID id, int versionNo, String action, String etag,
                                            String user, String password, boolean successful) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri("/api/v1/closes/" + id + "/transitions"))
                .header("Authorization", basic(user, password)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"versionNo\":" + versionNo + ",\"action\":\""
                        + action + "\",\"comment\":\"e2e\"}"));
        if (etag != null) request.header("If-Match", etag);
        HttpResponse<String> response = HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (successful) assertThat(response.statusCode()).as(action + " transition response").isEqualTo(200);
        return response;
    }

    private void reopen(UUID closeId, String etag) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                        uri("/api/v1/closes/" + closeId + "/reopen"))
                .header("Authorization", basic("approver1", "test-approver"))
                .header("Content-Type", "application/json").header("If-Match", etag)
                .POST(HttpRequest.BodyPublishers.ofString("{\"reason\":\"late data\"}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> get(String path, String user, String password) throws Exception {
        return get(path, user, password, "application/json");
    }

    private HttpResponse<String> get(String path, String user, String password, String accept) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri(path)).header("Accept", accept).GET();
        if (user != null) request.header("Authorization", basic(user, password));
        return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password)
                .getBytes(StandardCharsets.UTF_8));
    }

    private URI uri(String path) { return URI.create("http://localhost:" + port + path); }

    private void drainOutbox() {
        for (int attempt = 0; attempt < 100 && scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL") > 0; attempt++) {
            outbox.publishOnce();
        }
        assertThat(scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL")).isZero();
    }

    private void assertPublishedEventIdsOnce() {
        int expected = (int) scalar("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL");
        var props = new java.util.Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "s7-e2e-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        Set<String> eventIds = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("recon.events.v1"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (eventIds.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(java.time.Duration.ofMillis(200)).forEach(record -> {
                    var header = record.headers().lastHeader("event_id");
                    if (header != null) eventIds.add(new String(header.value(), StandardCharsets.UTF_8));
                });
            }
        }
        assertThat(eventIds).hasSize(expected);
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT id) FROM outbox WHERE published_at IS NOT NULL",
                Long.class)).isEqualTo((long) expected);
    }

    private long scalar(String sql) { return jdbc.queryForObject(sql, Long.class); }

    private void await(BooleanSupplier condition) {
        await(condition, "expected database state before timeout");
    }

    private void await(BooleanSupplier condition, String expected) {
        await(condition, () -> expected, 90);
    }

    private void await(BooleanSupplier condition, java.util.function.Supplier<String> expected) {
        await(condition, expected, 90);
    }

    private void await(BooleanSupplier condition, java.util.function.Supplier<String> expected, int timeoutSeconds) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            try { Thread.sleep(200); } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while polling E2E state", e);
            }
        }
        assertThat(condition.getAsBoolean()).as(expected.get()).isTrue();
    }

    private JsonNode read(String raw) {
        try { return json.readTree(raw); } catch (Exception e) { throw new IllegalStateException(e); }
    }
}
