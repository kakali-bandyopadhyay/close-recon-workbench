package dev.closerecon.service.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.service.BreakDetailsSchemaAssertions;
import dev.closerecon.service.TestDb;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.ingest.IngestStateService;
import dev.closerecon.service.runs.RunService;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.assertj.core.api.SoftAssertions;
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

/** Position, valuation and tax-lot reconciliation over several days, from Kafka feed to close sign-off. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "crw.scheduling.enabled=true",
        "crw.ingest.cutoff-lookback-days=10",
        "crw.ingest.cutoff-poll=PT1H",
        "crw.runs.consume-delay-ms=3600000",
        "crw.outbox.poll-ms=3600000"
})
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, BookReconciliationE2ETest.ClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class BookReconciliationE2ETest {
    private static final LocalDate DAY_1 = LocalDate.parse("2026-12-24");
    private static final LocalDate DAY_2 = LocalDate.parse("2026-12-28");
    private static final LocalDate DAY_3 = LocalDate.parse("2026-12-29");
    private static final String FUND = "EQUITY_LS";
    private static final String SEC_1 = "ZZ0000000016";
    private static final String SEC_2 = "ZZ0000000024";
    private static final String SEC_3 = "ZZ0000000032";
    private static final Map<String, String> TOPICS = Map.of(
            "INT_POS", "recon.internal.positions.v1",
            "INT_TRD", "recon.internal.trades.v1",
            "INT_CASH", "recon.internal.cash.v1",
            "INT_IBOR", "recon.internal.ibor.v1",
            "ABOR", "recon.abor.v1",
            "CUST_A", "recon.custodian.statements.v1",
            "CUST_B", "recon.custodian.statements.v1",
            "PB_A", "recon.pb.statements.v1",
            "PB_B", "recon.pb.statements.v1");

    static final class MutableTestClock extends Clock {
        private volatile Instant now = Instant.parse("2026-12-24T12:00:00Z");
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
        void set(Instant value) { now = value; }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class ClockConfig {
        @Bean @Primary MutableTestClock testClock() { return new MutableTestClock(); }
    }

    /** One feed record; the message id is fixed here so that tests can refer to it. */
    private record Row(UUID id, String type, ObjectNode payload) { }

    /** Records of one fund and day by source, in insertion order. */
    private static final class Day {
        private final Map<String, List<Row>> sources = new LinkedHashMap<>();

        UUID add(String source, String type, ObjectNode payload) {
            Row row = new Row(UUID.randomUUID(), type, payload);
            sources.computeIfAbsent(source, ignored -> new ArrayList<>()).add(row);
            return row.id();
        }
    }

    @Autowired MutableTestClock clock;
    @Autowired JdbcTemplate jdbc;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired ObjectMapper json;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired IngestStateService ingest;
    @Autowired RunService runs;
    @Value("${local.server.port}") int port;

    @BeforeEach
    void clean() {
        TestDb.reset(jdbc, transactionManager);
    }

    @Test
    void breaksKeepTheirIdentityAcrossDaysAndOverdueTimingBlocksSignOff() throws Exception {
        Day first = equityDay(DAY_1);
        UUID lateBuy = first.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-TIM", SEC_3, "USD", "TIM-BUY", "BUY", DAY_1, "100", "50", "21:30:00"));
        first.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-LOT", SEC_1, "USD", "LOT-SELL", "SELL", DAY_1, "150", "60", "15:00:00"));
        first.add("CUST_A", "HOLDING", position("ACC-LOT", "CA-0001", "USD", "250", "60"));
        first.add("CUST_A", "HOLDING", position("ACC-VAL", "CA-0002", "EUR", "1000", "101"));
        first.add("PB_A", "HOLDING", position("ACC-TIM", "PA-0003", "USD", "1100", "50"));
        UUID aborValuation = first.sources.get("ABOR").stream()
                .filter(row -> "ACC-VAL".equals(row.payload().path("account_id").asText())
                        && "ABOR_POSITION".equals(row.type()))
                .findFirst().orElseThrow().id();
        send(FUND, DAY_1, first);

        List<JsonNode> r4First = breaks(FUND, "R4", DAY_1);
        List<JsonNode> r5First = breaks(FUND, "R5", DAY_1);
        SoftAssertions table = new SoftAssertions();
        table.assertThat(summary(r4First)).as("R4 24 Dec").containsExactlyInAnyOrder(
                "ACC-VAL PRICE_DIFF 542.00", "ACC-VAL FX_RATE_DIFF 101.00", "ACC-TIM TIMING_EXPLAINED 5000.00");
        table.assertThat(summary(r5First)).as("R5 24 Dec").containsExactlyInAnyOrder(
                "ACC-LOT LOT_RELIEF_METHOD_MISMATCH 800.00",
                "ACC-TIM MISSING_EXTERNAL 5000.00", "ACC-TIM BOOK_COST_DIFF 5000.00");
        table.assertAll();

        assertThat(only(r4First, "ACC-VAL", "PRICE_DIFF").path("owner").asText()).isEqualTo("Pricing");
        assertThat(only(r4First, "ACC-VAL", "FX_RATE_DIFF").path("owner").asText()).isEqualTo("Treasury");
        JsonNode timing = only(r4First, "ACC-TIM", "TIMING_EXPLAINED");
        assertThat(timing.path("component").asText()).isEqualTo("QTY");
        assertThat(column("explaining_message_ids", timing)).contains(lateBuy.toString());
        JsonNode relief = only(r5First, "ACC-LOT", "LOT_RELIEF_METHOD_MISMATCH");
        assertThat(relief.path("details").path("cost_basis_shift_local").decimalValue().abs())
                .isEqualByComparingTo("800");
        assertThat(column("internal_ids", relief)).isEqualTo("[\"I:T13-D\"]");
        assertThat(column("external_ids", relief)).isEqualTo("[\"A:T13-W\"]");
        assertThat(json.readTree(column("linked_break_keys", relief))).hasSize(2);
        assertBridgeIsFullyAttributed(DAY_1);
        assertThat(prepare(FUND, "R4", DAY_1).statusCode()).as("R4 prepare 24 Dec").isEqualTo(200);

        Day second = equityDay(DAY_2);
        second.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-VAL", SEC_2, "EUR", "VAL-BUY-2", "BUY", DAY_2, "1", "101", "15:00:00"));
        send(FUND, DAY_2, second);
        List<JsonNode> r4Second = breaks(FUND, "R4", DAY_2);
        assertLaterDay(r4Second, r4First, DAY_2, 1, false);
        assertThat(prepare(FUND, "R4", DAY_2).statusCode()).as("R4 prepare 28 Dec").isEqualTo(200);

        Day third = equityDay(DAY_3);
        third.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-VAL", SEC_2, "EUR", "VAL-BUY-3", "BUY", DAY_3, "1", "101", "15:00:00"));
        send(FUND, DAY_3, third);
        List<JsonNode> r4Third = breaks(FUND, "R4", DAY_3);
        assertLaterDay(r4Third, r4First, DAY_3, 2, true);

        String overdueKey = only(r4Third, "ACC-TIM", "QTY_DIFF").path("breakKey").asText();
        HttpResponse<String> refused = prepare(FUND, "R4", DAY_3);
        assertThat(refused.statusCode()).isEqualTo(422);
        assertThat(json.readTree(refused.body()).path("refusal").asText()).isEqualTo("COMMENTARY_REQUIRED");
        assertThat(refused.body()).contains(overdueKey)
                .doesNotContain(only(r4Third, "ACC-VAL", "PRICE_DIFF").path("breakKey").asText())
                .doesNotContain(only(r4Third, "ACC-VAL", "FX_RATE_DIFF").path("breakKey").asText());
        comment(overdueKey, DAY_3);
        assertThat(prepare(FUND, "R4", DAY_3).statusCode()).as("R4 prepare after commentary").isEqualTo(200);

        String report = get("/api/v1/reports/ibor-abor-summary?fund=" + FUND + "&asOf=" + DAY_3, "text/csv").body();
        assertThat(report.replace("\"", "").lines()).containsExactlyInAnyOrder(
                "reconType,owner,reasonCode,ageBucket,count,usdEffect,withoutEffect",
                "R4,Pricing,PRICE_DIFF,2-5,1,542.00,0", "R4,Treasury,FX_RATE_DIFF,2-5,1,101.00,0",
                "R4,Trade Support,QTY_DIFF,2-5,1,5000.00,0",
                "R5,Fund Accounting,BOOK_COST_DIFF,2-5,1,5000.00,0", "R5,Fund Accounting,BOOK_COST_DIFF,0-1,1,800.00,0",
                "R5,Trade Support,MISSING_EXTERNAL,2-5,1,5000.00,0", "R5,Trade Support,MISSING_EXTERNAL,0-1,1,5800.00,0",
                "R5,Trade Support,MISSING_INTERNAL,0-1,1,5000.00,0");

        for (LocalDate date : List.of(DAY_1, DAY_2, DAY_3)) {
            assertThat(blockingChecks(FUND, date)).as("blocking checks " + date).isEmpty();
            for (String type : List.of("R4", "R5"))
                for (JsonNode row : breaks(FUND, type, date))
                    BreakDetailsSchemaAssertions.assertValid(row.path("details"));
        }

        // A late correction in the accounting book reopens only the two closes that use that book.
        finishClose(FUND, "R4", DAY_1, 1);
        lockWithComments(FUND, "R5", DAY_1);
        lockWithComments(FUND, "R1", DAY_1);
        ObjectNode corrected = aborPosition("ACC-VAL", "AB-0002", "EUR", "1000", "50000", "100.75", "1.0840");
        publish(FUND, DAY_1, "ABOR", 2, "CORRECTION", "REPLACE", aborValuation,
                List.of(new Row(UUID.randomUUID(), "ABOR_POSITION", corrected)));
        drainRuns();
        assertThat(jdbc.queryForList("SELECT c.recon_type FROM post_close_exception e "
                + "JOIN close c ON c.id=e.origin_close_id WHERE c.fund_id=? AND c.as_of_date=? "
                + "ORDER BY c.recon_type", String.class, FUND, DAY_1)).containsExactly("R4", "R5");
    }

    @Test
    void missingBookFeedsBlockOnlyTheBookReconciliations() throws Exception {
        String fund = "GLOBAL_MACRO";
        clock.set(Instant.parse("2026-12-24T21:45:00Z"));
        Day day = new Day();
        day.add("INT_POS", "POSITION", position("ACC-M", SEC_1, "USD", "100", "60"));
        day.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-M", SEC_1, "USD", "M-BUY", "BUY", DAY_1, "10", "60", "15:00:00"));
        day.add("INT_CASH", "CASH_BALANCE", cash("ACC-M"));
        day.add("CUST_B", "HOLDING", position("ACC-M", "CB-0001", "USD", "100", "60"));
        day.add("CUST_B", "CASH_BALANCE", cash("ACC-M"));
        day.add("PB_B", "TRADE_CONFIRM",
                trade("ACC-M", "PB-0001", "USD", "M-BUY", "BUY", DAY_1, "10", "60", null));
        send(fund, DAY_1, day);

        clock.set(Instant.parse("2026-12-24T23:00:00Z"));
        ingest.evaluateCutoffs(10);
        drainRuns();

        assertThat(runStatus(fund, "R4")).isEqualTo("BLOCKED_INCOMPLETE");
        assertThat(runStatus(fund, "R5")).isEqualTo("BLOCKED_INCOMPLETE");
        for (String type : List.of("R1", "R2A", "R2B", "R3"))
            assertThat(runStatus(fund, type)).as(type).isEqualTo("COMPLETE");
        List<JsonNode> provisional = breaks(fund, "R4", DAY_1);
        assertThat(provisional).isNotEmpty().allSatisfy(row -> {
            assertThat(row.path("episodeNo").asText("null")).isEqualTo("null");
            assertThat(row.path("status").asText("null")).isEqualTo("null");
            assertThat(row.path("ageBucket").asText("null")).isEqualTo("null");
        });
        lockWithComments(fund, "R1", DAY_1);
    }

    @Test
    void duplicateInputsExcludeOnlyTheirOwnPosition() throws Exception {
        String fund = "CREDIT";
        clock.set(Instant.parse("2026-12-24T21:45:00Z"));
        Day day = new Day();
        // Two lots with the same id.
        day.add("INT_POS", "POSITION", position("ACC-DUP", SEC_1, "USD", "200", "60"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-DUP", SEC_1, "USD", "60", "1"));
        day.add("INT_IBOR", "IBOR_LOT", lot("ACC-DUP", SEC_1, "USD", "D-1", "2026-10-01", 1, "100", "50", "100", "0"));
        day.add("INT_IBOR", "IBOR_LOT", lot("ACC-DUP", SEC_1, "USD", "D-1", "2026-10-02", 2, "100", "51", "100", "0"));
        day.add("ABOR", "ABOR_POSITION", aborPosition("ACC-DUP", "AB-0001", "USD", "200", "10100", "60", "1"));
        day.add("ABOR", "ABOR_LOT", lot("ACC-DUP", "AB-0001", "USD", "D-X", "2026-10-01", 1, "200", "50.5", "200", "0"));
        // Two valuations for the same position; the prices would give a break if the position were compared.
        day.add("INT_POS", "POSITION", position("ACC-TWO", SEC_2, "USD", "100", "70"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-TWO", SEC_2, "USD", "70", "1"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-TWO", SEC_2, "USD", "71", "1"));
        day.add("INT_IBOR", "IBOR_LOT", lot("ACC-TWO", SEC_2, "USD", "T-1", "2026-10-01", 1, "100", "50", "100", "0"));
        day.add("ABOR", "ABOR_POSITION", aborPosition("ACC-TWO", "AB-0002", "USD", "100", "5000", "75", "1"));
        day.add("ABOR", "ABOR_LOT", lot("ACC-TWO", "AB-0002", "USD", "T-X", "2026-10-01", 1, "100", "50", "100", "0"));
        // A clean position with a price difference of 100 x 0.50.
        addCleanPosition(day, "ACC-OK");
        day.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-OK", SEC_3, "USD", "OK-BUY", "BUY", DAY_1, "1", "50", "15:00:00"));
        send(fund, DAY_1, day);

        assertThat(runStatus(fund, "R4")).isEqualTo("COMPLETE");
        assertThat(runStatus(fund, "R5")).isEqualTo("COMPLETE");
        assertThat(summary(breaks(fund, "R4", DAY_1))).containsExactly("ACC-OK PRICE_DIFF 50.00");
        assertThat(breaks(fund, "R5", DAY_1)).isEmpty();
        List<String> lotMatches = jdbc.queryForList("SELECT m.internal_ids::text FROM match m "
                + "JOIN recon_run r ON r.id=m.run_id WHERE r.fund_id=? AND r.recon_type='R5'", String.class, fund);
        assertThat(lotMatches).containsExactlyInAnyOrder("[\"I:T-1\"]", "[\"I:OK-1\"]");
        assertThat(blockingChecks(fund, DAY_1)).contains("R4 R4_KEY_DUPLICATE", "R5 LOT_SEQ_INVALID");

        // The queue is not stuck: a later trigger of another fund is still processed.
        Day next = new Day();
        addCleanPosition(next, "ACC-NEXT");
        next.add("INT_TRD", "TRADE_ALLOCATION",
                trade("ACC-NEXT", SEC_3, "USD", "NEXT-BUY", "BUY", DAY_1, "1", "50", "15:00:00"));
        send("GLOBAL_MACRO", DAY_1, next);
        assertThat(runStatus("GLOBAL_MACRO", "R5")).isEqualTo("COMPLETE");
    }

    private void assertLaterDay(List<JsonNode> r4, List<JsonNode> r4First, LocalDate date, int age,
                                boolean overdue) throws Exception {
        SoftAssertions table = new SoftAssertions();
        table.assertThat(summary(r4)).as("R4 " + date).containsExactlyInAnyOrder(
                "ACC-VAL PRICE_DIFF 542.00", "ACC-VAL FX_RATE_DIFF 101.00", "ACC-TIM QTY_DIFF 5000.00");
        List<JsonNode> r5 = breaks(FUND, "R5", date);
        table.assertThat(summary(r5)).as("R5 " + date).containsExactlyInAnyOrder(
                "ACC-LOT MISSING_EXTERNAL 5800.00", "ACC-LOT MISSING_INTERNAL 5000.00",
                "ACC-LOT BOOK_COST_DIFF 800.00",
                "ACC-TIM MISSING_EXTERNAL 5000.00", "ACC-TIM BOOK_COST_DIFF 5000.00");
        table.assertAll();

        JsonNode before = only(r4First, "ACC-TIM", "TIMING_EXPLAINED");
        JsonNode now = only(r4, "ACC-TIM", "QTY_DIFF");
        assertThat(now.path("breakKey").asText()).isEqualTo(before.path("breakKey").asText());
        assertThat(now.path("episodeNo").asInt()).isEqualTo(1);
        assertThat(now.path("ageBusinessDays").asInt()).isEqualTo(age);
        for (JsonNode row : r4)
            assertThat(row.path("overdueTiming").asBoolean()).as("overdue " + row.path("accountId").asText())
                    .isEqualTo(overdue && "ACC-TIM".equals(row.path("accountId").asText()));
        for (String reason : List.of("PRICE_DIFF", "FX_RATE_DIFF"))
            assertThat(only(r4, "ACC-VAL", reason).path("breakKey").asText())
                    .isEqualTo(only(r4First, "ACC-VAL", reason).path("breakKey").asText());
        assertThat(column("internal_ids", only(r5, "ACC-LOT", "MISSING_EXTERNAL"))).isEqualTo("[\"I:T13-D\"]");
        assertThat(column("external_ids", only(r5, "ACC-LOT", "MISSING_INTERNAL"))).isEqualTo("[\"A:T13-W\"]");
        assertBridgeIsFullyAttributed(date);
    }

    private void assertBridgeIsFullyAttributed(LocalDate date) {
        Map<String, Object> bridge = jdbc.queryForMap("SELECT v.available,v.unattributed_usd FROM valuation_bridge v "
                + "JOIN recon_run r ON r.id=v.run_id WHERE r.fund_id=? AND r.as_of_date=? AND v.account_id='ACC-VAL'",
                FUND, date);
        assertThat(bridge.get("available")).isEqualTo(true);
        assertThat((BigDecimal) bridge.get("unattributed_usd")).isEqualByComparingTo("0");
    }

    /** Positions, valuations and lots of the three accounts; the caller adds the trades. */
    private Day equityDay(LocalDate date) {
        clock.set(date.atTime(21, 45).toInstant(ZoneOffset.UTC));
        Day day = new Day();
        boolean saleDay = date.equals(DAY_1);
        day.add("INT_POS", "POSITION", position("ACC-LOT", SEC_1, "USD", "250", "60"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-LOT", SEC_1, "USD", "60", "1"));
        day.add("ABOR", "ABOR_POSITION", aborPosition("ACC-LOT", "AB-0001", "USD", "250", "13000", "60", "1"));
        // The internal book relieves the oldest lots first, the accounting book the most expensive ones.
        if (saleDay) reliefLot(day, "INT_IBOR", "T13-A", "2026-10-01", 1, "50", "0", "100");
        reliefLot(day, "INT_IBOR", "T13-B", "2026-10-15", 2, "56", "50", saleDay ? "50" : "0");
        reliefLot(day, "INT_IBOR", "T13-C", "2026-11-02", 3, "52", "100", "0");
        reliefLot(day, "INT_IBOR", "T13-D", "2026-11-16", 4, "58", "100", "0");
        reliefLot(day, "ABOR", "T13-W", "2026-10-01", 1, "50", "100", "0");
        reliefLot(day, "ABOR", "T13-X", "2026-10-15", 2, "56", "50", saleDay ? "50" : "0");
        reliefLot(day, "ABOR", "T13-Y", "2026-11-02", 3, "52", "100", "0");
        if (saleDay) reliefLot(day, "ABOR", "T13-Z", "2026-11-16", 4, "58", "0", "100");

        day.add("INT_POS", "POSITION", position("ACC-VAL", SEC_2, "EUR", "1000", "101"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-VAL", SEC_2, "EUR", "101", "1.0850"));
        day.add("INT_IBOR", "IBOR_LOT",
                lot("ACC-VAL", SEC_2, "EUR", "V-1", "2026-10-01", 1, "1000", "50", "1000", "0"));
        day.add("ABOR", "ABOR_POSITION",
                aborPosition("ACC-VAL", "AB-0002", "EUR", "1000", "50000", "100.50", "1.0840"));
        day.add("ABOR", "ABOR_LOT",
                lot("ACC-VAL", "AB-0002", "EUR", "V-X", "2026-10-01", 1, "1000", "50", "1000", "0"));

        day.add("INT_POS", "POSITION", position("ACC-TIM", SEC_3, "USD", "1100", "50"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation("ACC-TIM", SEC_3, "USD", "50", "1"));
        day.add("INT_IBOR", "IBOR_LOT",
                lot("ACC-TIM", SEC_3, "USD", "M-1", "2026-10-01", 1, "1000", "50", "1000", "0"));
        day.add("INT_IBOR", "IBOR_LOT",
                lot("ACC-TIM", SEC_3, "USD", "M-2", "2026-12-24", 2, "100", "50", "100", "0"));
        day.add("ABOR", "ABOR_POSITION", aborPosition("ACC-TIM", "AB-0003", "USD", "1000", "50000", "50", "1"));
        day.add("ABOR", "ABOR_LOT",
                lot("ACC-TIM", "AB-0003", "USD", "M-X", "2026-10-01", 1, "1000", "50", "1000", "0"));
        return day;
    }

    private void reliefLot(Day day, String source, String id, String opened, int seq, String cost,
                           String remaining, String relieved) {
        boolean internal = "INT_IBOR".equals(source);
        day.add(source, internal ? "IBOR_LOT" : "ABOR_LOT", lot("ACC-LOT", internal ? SEC_1 : "AB-0001", "USD",
                id, opened, seq, "100", cost, remaining, relieved));
    }

    private void addCleanPosition(Day day, String account) {
        String prefix = account.substring(account.indexOf('-') + 1);
        day.add("INT_POS", "POSITION", position(account, SEC_3, "USD", "100", "50.50"));
        day.add("INT_IBOR", "IBOR_VALUATION", valuation(account, SEC_3, "USD", "50.50", "1"));
        day.add("INT_IBOR", "IBOR_LOT",
                lot(account, SEC_3, "USD", prefix + "-1", "2026-10-01", 1, "100", "40", "100", "0"));
        day.add("ABOR", "ABOR_POSITION", aborPosition(account, "AB-0003", "USD", "100", "4000", "50", "1"));
        day.add("ABOR", "ABOR_LOT",
                lot(account, "AB-0003", "USD", prefix + "-X", "2026-10-01", 1, "100", "40", "100", "0"));
    }

    private ObjectNode instrument(String account, String security, String currency) {
        return json.createObjectNode().put("account_id", account).put("security_id", security)
                .put("currency", currency);
    }

    private ObjectNode position(String account, String security, String currency, String quantity, String price) {
        return instrument(account, security, currency).put("quantity", new BigDecimal(quantity))
                .put("price", new BigDecimal(price));
    }

    private ObjectNode valuation(String account, String security, String currency, String price, String fx) {
        return instrument(account, security, currency).put("price", new BigDecimal(price))
                .put("fx_to_usd", new BigDecimal(fx));
    }

    private ObjectNode aborPosition(String account, String security, String currency, String quantity,
                                    String bookCost, String price, String fx) {
        return position(account, security, currency, quantity, price).put("book_cost", new BigDecimal(bookCost))
                .put("fx_to_usd", new BigDecimal(fx));
    }

    private ObjectNode lot(String account, String security, String currency, String id, String opened, int seq,
                           String openQty, String cost, String remaining, String relieved) {
        BigDecimal left = new BigDecimal(remaining);
        return instrument(account, security, currency).put("lot_id", id).put("open_trade_date", opened)
                .put("open_seq", seq).put("open_qty", new BigDecimal(openQty)).put("unit_cost", new BigDecimal(cost))
                .put("remaining_qty", left).put("relieved_qty_today", new BigDecimal(relieved))
                .put("status", left.signum() == 0 ? "CLOSED_TODAY" : "OPEN");
    }

    private ObjectNode trade(String account, String security, String currency, String id, String side,
                             LocalDate date, String quantity, String price, String utcTime) {
        ObjectNode payload = position(account, security, currency, quantity, price).put("trade_id", id)
                .put("block_id", id).put("side", side).put("trade_date", date.toString())
                .put("settlement_date", "2026-12-31")
                .put("settlement_cash", new BigDecimal(quantity).multiply(new BigDecimal(price)));
        if (utcTime != null) payload.put("trade_time", date + "T" + utcTime + "Z");
        return payload;
    }

    private ObjectNode cash(String account) {
        return json.createObjectNode().put("account_id", account).put("currency", "USD")
                .put("opening_balance", 1000).put("closing_balance", 1000);
    }

    private void send(String fund, LocalDate date, Day day) throws Exception {
        for (var source : day.sources.entrySet())
            publish(fund, date, source.getKey(), 1, "BASE", null, null, source.getValue());
        drainRuns();
    }

    /** Publishes one batch with its manifest and waits until the service reports it complete. */
    private void publish(String fund, LocalDate date, String source, int sequence, String kind, String action,
                         UUID corrects, List<Row> rows) throws Exception {
        String batch = UUID.randomUUID().toString();
        int schema = "INT_TRD".equals(source) ? 2 : 1;
        String producedAt = date + "T21:40:00Z";
        String key = fund + "|" + date;
        List<ContentHash.MessageDigestRow> digests = new ArrayList<>();
        for (Row row : rows) {
            ObjectNode message = json.createObjectNode().put("schema_version", schema)
                    .put("message_id", row.id().toString()).put("source_id", source).put("record_type", row.type())
                    .put("fund_id", fund).put("as_of_date", date.toString()).put("batch_id", batch)
                    .put("action", action).put("corrects", corrects == null ? null : corrects.toString())
                    .put("produced_at", producedAt);
            message.set("payload", row.payload());
            String raw = json.writeValueAsString(message);
            digests.add(new ContentHash.MessageDigestRow(row.id().toString(), ContentHash.sha256(
                    CanonicalJson.canonicalize(CanonicalJson.parse(raw).path("payload")))));
            kafka.send(TOPICS.get(source), key, raw).get(10, TimeUnit.SECONDS);
        }
        ObjectNode manifest = json.createObjectNode().put("schema_version", schema).put("batch_id", batch)
                .put("source_id", source).put("fund_id", fund).put("as_of_date", date.toString())
                .put("batch_seq", sequence).put("batch_kind", kind).put("record_count", rows.size())
                .put("content_hash", ContentHash.batch(digests)).put("produced_at", producedAt);
        kafka.send("recon.control.v1", key, json.writeValueAsString(manifest)).get(10, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM batch_manifest "
                + "WHERE batch_id=CAST(? AS uuid) AND status='COMPLETE')", Boolean.class, batch))) {
            assertThat(System.nanoTime()).as(source + " " + date + " complete before timeout; stored="
                    + jdbc.queryForObject("SELECT count(*) FROM ingest_message WHERE batch_id=CAST(? AS uuid)",
                            Long.class, batch) + " of " + rows.size()).isLessThan(deadline);
            Thread.sleep(100);
        }
    }

    private void drainRuns() {
        for (int attempt = 0; attempt < 20 && pendingTriggers() > 0; attempt++) runs.consumePending();
        assertThat(pendingTriggers()).as("unconsumed run triggers").isZero();
    }

    private long pendingTriggers() {
        return jdbc.queryForObject("SELECT count(*) FROM run_trigger WHERE consumed_at IS NULL", Long.class);
    }

    private List<JsonNode> breaks(String fund, String type, LocalDate date) throws Exception {
        HttpResponse<String> response = get("/api/v1/breaks?fundId=" + fund + "&asOfDate=" + date
                + "&reconType=" + type, "application/json");
        assertThat(response.statusCode()).isEqualTo(200);
        List<JsonNode> rows = new ArrayList<>();
        json.readTree(response.body()).path("breaks").forEach(rows::add);
        return rows;
    }

    private HttpResponse<String> get(String path, String accept) throws Exception {
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(uri(path)).header("Accept", accept)
                .header("Authorization", basic("preparer1", "test-preparer")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** "account reason effect" per break; the effect without its sign, at two decimals. */
    private List<String> summary(List<JsonNode> rows) {
        return rows.stream().map(row -> row.path("accountId").asText() + " " + row.path("reasonCode").asText() + " "
                + (row.path("usdEffect").isNumber()
                        ? row.path("usdEffect").decimalValue().abs().setScale(2, java.math.RoundingMode.HALF_UP)
                        : row.path("usdEffectStatus").asText())).toList();
    }

    private JsonNode only(List<JsonNode> rows, String account, String reason) {
        List<JsonNode> found = rows.stream().filter(row -> account.equals(row.path("accountId").asText())
                && reason.equals(row.path("reasonCode").asText())).toList();
        assertThat(found).as(account + " " + reason).hasSize(1);
        return found.getFirst();
    }

    private String column(String name, JsonNode row) {
        return jdbc.queryForObject("SELECT " + name + "::text FROM break WHERE id=CAST(? AS uuid)",
                String.class, row.path("id").asText());
    }

    private List<String> blockingChecks(String fund, LocalDate date) {
        return jdbc.queryForList("SELECT d.recon_type||' '||d.code FROM dq_result d JOIN recon_run r ON r.id=d.run_id "
                + "WHERE r.fund_id=? AND r.as_of_date=? AND r.recon_type IN ('R4','R5') AND d.severity='BLOCKING'",
                String.class, fund, date);
    }

    private String runStatus(String fund, String type) {
        return jdbc.queryForObject("SELECT status FROM recon_run WHERE fund_id=? AND recon_type=? AND as_of_date=? "
                + "ORDER BY run_seq DESC LIMIT 1", String.class, fund, type, DAY_1);
    }

    private void comment(String breakKey, LocalDate date) {
        jdbc.update("INSERT INTO commentary(id,break_key,as_of_date,actor,comment) VALUES (?,?,?,?,?)",
                UUID.randomUUID(), breakKey, date, "preparer1", "checked with fund accounting");
    }

    private HttpResponse<String> prepare(String fund, String type, LocalDate date) throws Exception {
        return transition(fund, type, date, "PREPARE", 0, "preparer1", "test-preparer");
    }

    private void lockWithComments(String fund, String type, LocalDate date) throws Exception {
        jdbc.queryForList("SELECT DISTINCT b.break_key FROM break b JOIN recon_run r ON r.id=b.run_id "
                        + "WHERE r.fund_id=? AND r.recon_type=? AND r.as_of_date=?", String.class, fund, type, date)
                .forEach(key -> comment(key, date));
        assertThat(prepare(fund, type, date).statusCode()).as(type + " prepare").isEqualTo(200);
        finishClose(fund, type, date, 1);
    }

    /** Reviews and approves a prepared close; the approval locks it. */
    private void finishClose(String fund, String type, LocalDate date, int etag) throws Exception {
        assertThat(transition(fund, type, date, "REVIEW", etag, "reviewer1", "test-reviewer").statusCode())
                .as(type + " review").isEqualTo(200);
        assertThat(transition(fund, type, date, "APPROVE", etag + 1, "approver1", "test-approver").statusCode())
                .as(type + " approve").isEqualTo(200);
        assertThat(jdbc.queryForObject("SELECT v.status FROM close_version v JOIN close c ON c.id=v.close_id "
                + "WHERE c.fund_id=? AND c.recon_type=? AND c.as_of_date=? ORDER BY v.version_no DESC LIMIT 1",
                String.class, fund, type, date)).isEqualTo("LOCKED");
    }

    private HttpResponse<String> transition(String fund, String type, LocalDate date, String action, int etag,
                                            String user, String password) throws Exception {
        Map<String, Object> close = jdbc.queryForMap("SELECT c.id,max(v.version_no) AS version_no FROM close c "
                + "JOIN close_version v ON v.close_id=c.id WHERE c.fund_id=? AND c.recon_type=? AND c.as_of_date=? "
                + "GROUP BY c.id", fund, type, date);
        String body = json.writeValueAsString(Map.of("versionNo", close.get("version_no"), "action", action,
                "comment", "end of day"));
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(
                        uri("/api/v1/closes/" + close.get("id") + "/transitions"))
                .header("Authorization", basic(user, password)).header("Content-Type", "application/json")
                .header("If-Match", "\"" + etag + "\"").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password)
                .getBytes(StandardCharsets.UTF_8));
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }
}
