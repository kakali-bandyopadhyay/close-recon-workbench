package dev.closerecon.service.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.match.PassLabel;
import dev.closerecon.service.BreakDetailsSchemaAssertions;
import dev.closerecon.service.TestDb;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.runs.RunService;
import dev.closerecon.simulator.SimulatorApplication;
import dev.closerecon.simulator.gen.BookScenarioGenerator;
import dev.closerecon.simulator.gen.Csv;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.math.BigDecimal;
import java.math.RoundingMode;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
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
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The simulator's two-book feeds of one fund, from Kafka to locked closes, a late correction and a reopen.
 * The test starts the runs itself, so the scheduler is off.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "crw.scheduling.enabled=false")
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, BookSimulatorE2ETest.ClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class BookSimulatorE2ETest {
    private static final String FUND = "EQUITY_LS";
    private static final LocalDate CLOSE_DATE = LocalDate.parse("2026-12-24");
    private static final LocalDate LAST_DATE = LocalDate.parse("2026-12-29");
    private static final List<String> TYPES = List.of("R4", "R5");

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
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired ObjectMapper json;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired RunService runs;
    @Value("${local.server.port}") int port;

    @BeforeEach
    void clean() {
        TestDb.reset(jdbc, transactionManager);
    }

    @Test
    void simulatedBooksReachLockedClosesAndALateCorrectionReopensThem() throws Exception {
        Scenario scenario = new BookScenarioGenerator(Path.of("..", "config")).generate(42);
        List<Map<String, String>> truth = Csv.rows(scenario.groundTruth()).stream()
                .filter(row -> FUND.equals(row.get("fund_id"))).toList();

        publish(scenario, "BASE");
        clock.set(Instant.parse("2026-12-29T23:00:00Z"));
        for (LocalDate date : SimulatorGenerator.DAYS)
            for (String type : TYPES) assertRunEqualsTruth(truth, "BASE", type, date);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM recon_run WHERE status<>'COMPLETE'", Long.class)).isZero();
        assertThat(jdbc.queryForList("SELECT DISTINCT code FROM dq_result", String.class)).isEmpty();
        assertThat(episodes()).containsExactlyInAnyOrderElementsOf(Csv.rows(scenario.groundTruthEpisodes()).stream()
                .filter(row -> FUND.equals(row.get("fund_id")))
                .map(row -> String.join(" ", row.get("recon_type"), row.get("break_key"), row.get("episode_no"),
                        row.get("first_seen"), row.get("last_seen"), row.get("resolved_on"), row.get("status")))
                .toList());
        assertNamedEpisodes(truth);

        for (String type : TYPES) lock(type, 1);
        List<String> lockedVersions = versionRows(1);
        assertThat(exceptionStates()).isEmpty();

        publish(scenario, "LATE");
        assertThat(exceptionStates()).containsExactly("R4 LATE_DATA OPEN", "R5 LATE_DATA OPEN");
        assertThat(versionRows(1)).isEqualTo(lockedVersions);

        for (String type : TYPES) reopen(type);
        drainRuns();
        assertThat(exceptionStates()).containsExactly("R4 LATE_DATA REOPEN_PENDING", "R5 LATE_DATA REOPEN_PENDING");
        for (String type : TYPES) {
            assertRunEqualsTruth(truth, "LATE", type, CLOSE_DATE);
            lock(type, 2);
        }
        assertThat(effects("BK-E21", CLOSE_DATE)).containsExactly("R4 PRICE_DIFF -50.00", "R5 BOOK_COST_DIFF 50.00");
        assertThat(versionRows(1)).isEqualTo(lockedVersions);
        assertThat(exceptionStates())
                .containsExactly("R4 LATE_DATA RESOLVED_BY_REOPEN", "R5 LATE_DATA RESOLVED_BY_REOPEN");
    }

    /** Compares the run of the latest close version, which is the run that the close is signed off on. */
    private void assertRunEqualsTruth(List<Map<String, String>> truth, String stage, String type, LocalDate date) {
        String run = jdbc.queryForObject("SELECT v.run_id FROM close_version v JOIN close c ON c.id=v.close_id "
                + "WHERE c.fund_id=? AND c.recon_type=? AND c.as_of_date=? ORDER BY v.version_no DESC LIMIT 1",
                String.class, FUND, type, date);
        List<String> expected = truth.stream().filter(row -> stage.equals(row.get("stage")))
                .filter(row -> type.equals(row.get("recon_type")) && date.toString().equals(row.get("as_of_date")))
                .map(row -> String.join(" ", row.get("pass"), row.get("reason_code"), row.get("component"),
                        row.get("internal_ids"), row.get("external_ids"), row.get("usd_effect"),
                        row.get("usd_effect_status"), row.get("owner"), row.get("break_key"))).toList();
        List<String> actual = new ArrayList<>(jdbc.query("SELECT match_type,internal_ids::text,external_ids::text "
                + "FROM match WHERE run_id=?", (rs, n) -> String.join(" ", pass(rs.getString(1)), "", "",
                        ids(rs.getString(2)), ids(rs.getString(3)), "", "", "", ""), run));
        actual.addAll(jdbc.query("SELECT details->>'pass',reason_code,component,internal_ids::text,external_ids::text,"
                + "usd_effect,usd_effect_status,owner_team,break_key,details::text FROM break WHERE run_id=?",
                (rs, n) -> {
                    BreakDetailsSchemaAssertions.assertValid(read(rs.getString(10)));
                    return String.join(" ", pass(rs.getString(1)), rs.getString(2),
                            rs.getString(3) == null ? "" : rs.getString(3), ids(rs.getString(4)), ids(rs.getString(5)),
                            money(rs.getBigDecimal(6)), rs.getString(7), rs.getString(8), rs.getString(9));
                }, run));
        assertThat(actual).as(stage + " " + type + " " + date).containsExactlyInAnyOrderElementsOf(expected);
    }

    private void assertNamedEpisodes(List<Map<String, String>> truth) throws Exception {
        String neverArrives = breakKey(truth, "E10", "R4", "QTY_DIFF");
        String arrivesNextDay = breakKey(truth, "E09", "R4", "TIMING_EXPLAINED");
        String extraLot = breakKey(truth, "E05", "R5", "MISSING_INTERNAL");
        assertThat(episodes()).contains(
                "R4 " + neverArrives + " 1 2026-12-24 2026-12-29  OPEN",
                "R4 " + arrivesNextDay + " 1 2026-12-24 2026-12-24 2026-12-28 RESOLVED",
                "R5 " + extraLot + " 1 2026-12-24 2026-12-28 2026-12-29 RESOLVED");
        List<JsonNode> overdue = new ArrayList<>();
        for (String type : TYPES)
            read(get("/api/v1/breaks?fundId=" + FUND + "&asOfDate=" + LAST_DATE + "&reconType=" + type).body())
                    .path("breaks").forEach(row -> { if (row.path("overdueTiming").asBoolean()) overdue.add(row); });
        assertThat(overdue).singleElement().satisfies(row -> {
            assertThat(row.path("breakKey").asText()).isEqualTo(neverArrives);
            assertThat(row.path("ageBusinessDays").asInt()).isEqualTo(2);
        });
    }

    private static String breakKey(List<Map<String, String>> truth, String caseId, String type, String reason) {
        return truth.stream().filter(row -> caseId.equals(row.get("case_id")) && type.equals(row.get("recon_type"))
                && reason.equals(row.get("reason_code"))).findFirst().orElseThrow().get("break_key");
    }

    private List<String> episodes() {
        return jdbc.query("SELECT recon_type,break_key,episode_no,first_seen,last_seen,resolved_on,status "
                + "FROM break_episode WHERE fund_id=?", (rs, n) -> String.join(" ", rs.getString(1), rs.getString(2),
                        rs.getString(3), rs.getString(4), rs.getString(5),
                        rs.getString(6) == null ? "" : rs.getString(6), rs.getString(7)), FUND);
    }

    /** Reason and effect of an account's breaks in the latest close version of the day. */
    private List<String> effects(String account, LocalDate date) {
        return jdbc.query("SELECT b.recon_type,b.reason_code,b.usd_effect FROM break b JOIN close_version v "
                + "ON v.run_id=b.run_id JOIN close c ON c.id=v.close_id WHERE b.account_id=? AND c.as_of_date=? "
                + "AND v.version_no=(SELECT max(x.version_no) FROM close_version x WHERE x.close_id=c.id) "
                + "ORDER BY b.recon_type,b.reason_code",
                (rs, n) -> rs.getString(1) + " " + rs.getString(2) + " " + money(rs.getBigDecimal(3)), account, date);
    }

    private List<String> exceptionStates() {
        return jdbc.queryForList("SELECT c.recon_type||' '||e.kind||' '||e.status FROM post_close_exception e "
                + "JOIN close c ON c.id=e.origin_close_id ORDER BY c.recon_type", String.class);
    }

    private List<String> versionRows(int version) {
        return jdbc.queryForList("SELECT to_jsonb(v)::text FROM close_version v JOIN close c ON c.id=v.close_id "
                + "WHERE c.as_of_date=? AND v.version_no=? ORDER BY c.recon_type", String.class, CLOSE_DATE, version);
    }

    // Feeds and runs

    private void publish(Scenario scenario, String phase) throws Exception {
        List<SimulatorApplication.PublishEvent> events =
                SimulatorApplication.publishEvents(scenario, phase, FUND, null);
        for (var event : events) kafka.send(event.topic(), event.key(), event.message());
        kafka.flush();
        List<String> batches = events.stream().filter(SimulatorApplication.PublishEvent::manifest)
                .map(SimulatorApplication.PublishEvent::batchId).toList();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300);
        while (completeBatches(batches) < batches.size()) {
            assertThat(System.nanoTime()).as("%s: %d of %d batches complete, %d of %d records stored", phase,
                    completeBatches(batches), batches.size(),
                    jdbc.queryForObject("SELECT count(*) FROM ingest_message", Long.class),
                    events.size() - batches.size()).isLessThan(deadline);
            Thread.sleep(200);
        }
        drainRuns();
    }

    private int completeBatches(List<String> batches) {
        return jdbc.queryForList("SELECT batch_id::text FROM batch_manifest WHERE status='COMPLETE'", String.class)
                .stream().filter(batches::contains).toList().size();
    }

    private void drainRuns() {
        for (int attempt = 0; attempt < 50 && pendingTriggers() > 0; attempt++) runs.consumePending();
        assertThat(pendingTriggers()).as("unconsumed run triggers").isZero();
    }

    private long pendingTriggers() {
        return jdbc.queryForObject("SELECT count(*) FROM run_trigger WHERE consumed_at IS NULL", Long.class);
    }

    // Sign-off

    private void lock(String type, int version) throws Exception {
        UUID close = closeId(type);
        jdbc.update("INSERT INTO commentary(id,break_key,as_of_date,actor,comment) SELECT gen_random_uuid(),k.break_key,"
                + "c.as_of_date,'preparer1','checked with fund accounting' FROM close c JOIN close_version v "
                + "ON v.close_id=c.id CROSS JOIN LATERAL (SELECT DISTINCT break_key FROM break WHERE run_id=v.run_id) k "
                + "WHERE c.id=? AND v.version_no=?", close, version);
        transition(close, version, "PREPARE", 0, "preparer1", "test-preparer");
        transition(close, version, "REVIEW", 1, "reviewer1", "test-reviewer");
        transition(close, version, "APPROVE", 2, "approver1", "test-approver");
        assertThat(jdbc.queryForObject("SELECT status FROM close_version WHERE close_id=? AND version_no=?",
                String.class, close, version)).isEqualTo("LOCKED");
    }

    private void transition(UUID close, int version, String action, int etag, String user, String password)
            throws Exception {
        HttpResponse<String> response = post("/api/v1/closes/" + close + "/transitions", etag, user, password,
                Map.of("versionNo", version, "action", action, "comment", "end of day"));
        assertThat(response.statusCode()).as(action + " " + response.body()).isEqualTo(200);
    }

    private void reopen(String type) throws Exception {
        UUID close = closeId(type);
        int etag = jdbc.queryForObject("SELECT version FROM close_version WHERE close_id=? AND version_no=1",
                Integer.class, close);
        HttpResponse<String> response = post("/api/v1/closes/" + close + "/reopen", etag, "approver1",
                "test-approver", Map.of("reason", "late accounting correction"));
        assertThat(response.statusCode()).as("reopen " + response.body()).isEqualTo(200);
    }

    private UUID closeId(String type) {
        return jdbc.queryForObject("SELECT id FROM close WHERE fund_id=? AND recon_type=? AND as_of_date=?",
                UUID.class, FUND, type, CLOSE_DATE);
    }

    private HttpResponse<String> post(String path, int etag, String user, String password, Map<String, Object> body)
            throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(uri(path))
                .header("Authorization", basic(user, password)).header("Content-Type", "application/json")
                .header("If-Match", "\"" + etag + "\"")
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(uri(path))
                .header("Accept", "application/json").header("Authorization", basic("preparer1", "test-preparer"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return response;
    }

    private static String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password)
                .getBytes(StandardCharsets.UTF_8));
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    // Values

    private static String pass(String name) {
        return PassLabel.valueOf(name).csv();
    }

    private static String money(BigDecimal value) {
        return value == null ? "" : value.setScale(2, RoundingMode.HALF_EVEN).toPlainString();
    }

    private String ids(String array) {
        List<String> ids = new ArrayList<>();
        read(array).forEach(id -> ids.add(id.asText()));
        return ids.stream().sorted().collect(Collectors.joining("|"));
    }

    private JsonNode read(String raw) {
        try {
            return json.readTree(raw);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
