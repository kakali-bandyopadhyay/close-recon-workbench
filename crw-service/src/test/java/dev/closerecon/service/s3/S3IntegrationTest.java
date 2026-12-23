package dev.closerecon.service.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.BreakDetailsSchemaAssertions;
import dev.closerecon.service.ingest.IngestStateService;
import dev.closerecon.service.reference.MatcherBuildInfo;
import dev.closerecon.service.reference.ReferenceSnapshots;
import dev.closerecon.service.runs.ActiveSet;
import dev.closerecon.service.runs.ActiveSetLoader;
import dev.closerecon.service.runs.RunService;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "spring.kafka.listener.auto-startup=false",
      "crw.scheduling.enabled=false",
      "crw.runs.consume-delay-ms=3600000",
      "crw.ingest.cutoff-poll=PT1H"
    })
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, S3IntegrationTest.TestClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class S3IntegrationTest {
  private static final LocalDate D = LocalDate.parse("2026-12-21");
  private static final String VALID_ISIN = "ZZ0000000016";

  static final class MutableTestClock extends Clock {
    private volatile Instant instant = Instant.parse("2026-12-21T12:00:00Z");

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return instant;
    }

    void set(Instant value) {
      instant = value;
    }
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class TestClockConfig {
    @Bean
    @Primary
    MutableTestClock testClock() {
      return new MutableTestClock();
    }
  }

  @Autowired JdbcTemplate jdbc;
  @Autowired org.springframework.transaction.PlatformTransactionManager transactionManager;
  @Autowired ObjectMapper mapper;
  @Autowired IngestStateService ingest;
  @Autowired RunService runs;
  @Autowired ReferenceSnapshots snapshots;
  @Autowired MatcherBuildInfo buildInfo;
  @Autowired ActiveSetLoader activeSets;
  @Autowired MutableTestClock clock;

  @org.springframework.beans.factory.annotation.Value("${local.server.port}")
  int port;

  @BeforeEach
  void cleanMutableTables() {
    clock.set(Instant.parse("2026-12-21T12:00:00Z"));
    dev.closerecon.service.TestDb.reset(jdbc, transactionManager);
  }

  @Test
  void v3ConstraintsAndAppendOnlyTriggersAreInstalled() {
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM information_schema.columns WHERE table_name='recon_run' AND"
                    + " column_name='input_digest'",
                Integer.class))
        .isEqualTo(1);
    UUID close = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (?,?,?,?)",
        close,
        "CREDIT",
        "R1",
        D);
    String snapshot = ContentHash.sha256(UUID.randomUUID().toString());
    jdbc.update(
        "INSERT INTO reference_snapshot(id,kind,canonical_content) VALUES (?,?,?::jsonb)",
        snapshot,
        "TEST",
        "{}");
    jdbc.update(
        "INSERT INTO audit_event(close_id,to_state,actor,role,hash) VALUES (?,?,?,?,?)",
        close,
        "OPEN",
        "preparer1",
        "PREPARER",
        "a".repeat(64));
    jdbc.update(
        "INSERT INTO close_version_supersession(close_id,from_version,to_version,reason,actor)"
            + " VALUES (?,?,?,?,?)",
        close,
        1,
        2,
        "reopen",
        "approver1");
    jdbc.update(
        "INSERT INTO exception_assignment(exception_id,close_id,reason) VALUES (?,?,?)",
        UUID.randomUUID(),
        close,
        "initial");

    assertMutationRejected("UPDATE audit_event SET comment='x'");
    assertMutationRejected("DELETE FROM audit_event");
    assertMutationRejected("TRUNCATE audit_event");
    assertMutationRejected("UPDATE reference_snapshot SET kind='x'");
    assertMutationRejected("DELETE FROM reference_snapshot");
    assertMutationRejected("UPDATE close_version_supersession SET reason='x'");
    assertMutationRejected("DELETE FROM close_version_supersession");
    assertMutationRejected("UPDATE exception_assignment SET reason='x'");
    assertMutationRejected("DELETE FROM exception_assignment");
  }

  @Test
  void referenceReloadIsIdempotentAndFxChangeCreatesOnlyNewFxSnapshot() {
    Map<String, String> first = snapshots.reload();
    Map<String, Integer> counts = snapshotCounts();
    Map<String, String> second = snapshots.reload();
    assertThat(second).isEqualTo(first);
    assertThat(snapshotCounts()).isEqualTo(counts);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM security", Integer.class)).isEqualTo(1530);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM security_xref", Integer.class))
        .isEqualTo(7650);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM fx_rate WHERE rate_date BETWEEN '2026-12-21' AND"
                    + " '2026-12-31'",
                Integer.class))
        .isGreaterThanOrEqualTo(33);

    List<ReferenceSnapshots.FxRate> rates =
        jdbc.query(
            "SELECT rate_date,from_ccy,to_ccy,rate FROM fx_rate ORDER BY rate_date,from_ccy",
            (rs, n) ->
                new ReferenceSnapshots.FxRate(
                    rs.getDate(1).toLocalDate(),
                    rs.getString(2),
                    rs.getString(3),
                    rs.getBigDecimal(4)));
    ReferenceSnapshots.FxRate original = rates.getFirst();
    List<ReferenceSnapshots.FxRate> changed = new ArrayList<>(rates);
    changed.set(
        0,
        new ReferenceSnapshots.FxRate(
            original.date(),
            original.fromCurrency(),
            original.toCurrency(),
            original.rate().add(new BigDecimal("0.0001"))));
    Map<String, String> beforeChange = snapshots.current();
    String fxId = snapshots.publishFxRates(changed);
    Map<String, String> afterChange = snapshots.current();
    assertThat(fxId).isNotEqualTo(beforeChange.get("FX"));
    assertThat(afterChange).containsEntry("FX", fxId);
    assertThat(afterChange.entrySet())
        .filteredOn(e -> !e.getKey().equals("FX"))
        .containsExactlyInAnyOrderElementsOf(
            beforeChange.entrySet().stream().filter(e -> !e.getKey().equals("FX")).toList());
    assertThat(snapshotCounts().get("FX")).isEqualTo(counts.get("FX") + 1);
  }

  @Test
  void buildIdIsDeterministicAndUsesSpecByteHashing() throws Exception {
    Path project = Path.of("").toAbsolutePath().getParent();
    Path script = project.resolve("build-tools/BuildId.java");
    Path sourceCore = project.resolve("crw-core");
    Path base = Files.createTempDirectory("crw-buildid-");
    Path copy = base.resolve("copy");
    copyBuildInput(sourceCore, copy.resolve("crw-core"), false, false);
    String first = runBuildId(script, copy);
    String second = runBuildId(script, copy);
    assertThat(second).isEqualTo(first);

    Path crlf = base.resolve("crlf");
    copyBuildInput(sourceCore, crlf.resolve("crw-core"), true, false);
    assertThat(runBuildId(script, crlf)).isNotEqualTo(first);

    Path changed = base.resolve("changed");
    copyBuildInput(sourceCore, changed.resolve("crw-core"), false, true);
    assertThat(runBuildId(script, changed)).isNotEqualTo(first);
    assertThat(buildInfo.matcherBuildId()).matches("[0-9a-f]{64}");
  }

  @Test
  void bookRunsUseTheirOwnExpectedSourcesAndReferenceSnapshots() {
    sendBase("INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("ACC1", "10"));
    sendBase("INT_TRD", "TRADE_ALLOCATION", "CREDIT", D, null, null, tradePayload());
    sendBase("INT_IBOR", "IBOR_VALUATION", "CREDIT", D, null, null,
        iborValuationPayload("ZZ0000000016"));
    sendBase("ABOR", "ABOR_POSITION", "CREDIT", D, null, null,
        aborPositionPayload("AB-0001"));
    RunService.RunResult r4 = runs.createDirect("CREDIT", "R4", D);
    RunService.RunResult r5 = runs.createDirect("CREDIT", "R5", D);

    assertThat(r4.status()).isEqualTo("COMPLETE");
    assertThat(r5.status()).isEqualTo("COMPLETE");
    for (RunService.RunResult result : List.of(r4, r5)) {
      Map<String, Object> run =
          jdbc.queryForMap(
              "SELECT expected_sources_snapshot_id,security_terms_snapshot_id,ownership_snapshot_id "
                  + "FROM recon_run WHERE id=?",
              result.id());
      assertThat(run.get("expected_sources_snapshot_id")).isNotNull();
      assertThat(run.get("security_terms_snapshot_id")).isNotNull();
      assertThat(run.get("ownership_snapshot_id")).isNotNull();
      jdbc.query(
          "SELECT details::text FROM break WHERE run_id=?",
          rs -> {
            try {
              BreakDetailsSchemaAssertions.assertValid(mapper.readTree(rs.getString(1)));
            } catch (Exception e) {
              throw new IllegalStateException(e);
            }
          },
          result.id());
    }
  }

  @Test
  void r5QuantityBreakPersistsLotKeysAndReasonSpecificUsdEffect() {
    sendBase("INT_TRD", "TRADE_ALLOCATION", "EQUITY_LS", D, null, null, tradePayload());
    sendBase("INT_IBOR", "IBOR_LOT", "EQUITY_LS", D, null, null,
        lotPayload("ZZ0000000016", "IBOR-LOT-1", "10", "5"));
    sendBase("ABOR", "ABOR_LOT", "EQUITY_LS", D, null, null,
        lotPayload("AB-0001", "ABOR-LOT-1", "8", "5"));

    RunService.RunResult result = runs.createDirect("EQUITY_LS", "R5", D);
    List<Map<String, Object>> persisted =
        jdbc.queryForList("SELECT reason_code,internal_ids::text,external_ids::text,details::text "
            + "FROM break WHERE run_id=?", result.id());
    assertThat(persisted).as("R5 persisted breaks").isNotEmpty();
    assertThat(persisted).extracting(row -> row.get("reason_code")).contains("QTY_DIFF");
    Map<String, Object> row =
        jdbc.queryForMap(
            "SELECT internal_ids::text,external_ids::text,usd_effect,usd_effect_status "
                + "FROM break WHERE run_id=? AND reason_code='QTY_DIFF'",
            result.id());

    assertThat(row.get("internal_ids")).isEqualTo("[\"I:IBOR-LOT-1\"]");
    assertThat(row.get("external_ids")).isEqualTo("[\"A:ABOR-LOT-1\"]");
    assertThat((BigDecimal) row.get("usd_effect")).isEqualByComparingTo("10.00");
    assertThat(row.get("usd_effect_status")).isEqualTo("COMPUTED");
  }

  @Test
  void breakDetailsRoundMoneyInJsonAndCsvWithoutScientificNotation() throws Exception {
    sendBase("INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "10"));
    sendBase("CUST_A", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "11"));
    sendBase("PB_B", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    RunService.RunResult run = runs.createDirect("CREDIT", "R1", D);
    String details = "{\"kind\":\"R5.LOT_RELIEF_METHOD_MISMATCH\",\"ibor_method\":\"FIFO\","
        + "\"abor_method\":\"HIFO\",\"cost_basis_shift_local\":13561.643835616438,"
        + "\"cost_basis_shift_usd\":13561643.835616438,\"book_cost_diff_local\":13561.643835616438,"
        + "\"book_cost_diff_usd\":13561643.835616438,\"fx_flag\":null}";
    jdbc.update("UPDATE break SET details=?::jsonb WHERE run_id=?", details, run.id());

    var jsonResponse = httpGet("/api/v1/breaks?fundId=CREDIT&asOfDate=" + D + "&reconType=R1", null,
        "preparer1", "test-preparer");
    JsonNode detail = mapper.readTree(jsonResponse.body()).path("breaks").get(0).path("details");
    assertThat(detail.path("cost_basis_shift_local").decimalValue()).isEqualByComparingTo("13561.64");
    assertThat(detail.path("cost_basis_shift_usd").decimalValue()).isEqualByComparingTo("13561643.84");

    var csvResponse = httpGet("/api/v1/breaks?fundId=CREDIT&asOfDate=" + D + "&reconType=R1", "text/csv",
        "preparer1", "test-preparer");
    assertThat(csvResponse.body()).contains("13561.64", "13561643.84");
    assertThat(csvResponse.body()).doesNotContain("1.3561643835616438E7", "1.3561644E7");
  }

  @Test
  void breaksAndAgeingReportsKeepEarlierBreaksAndBlockedRunFallback() throws Exception {
    sendBase("INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "10"));
    sendBase("CUST_A", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "11"));
    sendBase("PB_B", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    RunService.RunResult run = runs.createDirect("CREDIT", "R1", D);
    snapshots.publishFxRates(List.of(new ReferenceSnapshots.FxRate(D, "USD", "USD", BigDecimal.ONE)));
    RunService.RunResult correction = runs.createDirect("CREDIT", "R1", D);
    assertThat(correction.id()).isNotEqualTo(run.id());
    String effectiveBreakKey = jdbc.queryForObject("SELECT break_key FROM break WHERE run_id=? LIMIT 1",
        String.class, correction.id());
    jdbc.update("UPDATE break_episode SET status='RESOLVED',resolved_on=?,last_seen=? WHERE break_key=?",
        D.plusDays(1), D, effectiveBreakKey);
    jdbc.update("INSERT INTO break_episode(id,break_key,episode_no,first_seen,last_seen,status,fund_id,recon_type) "
        + "VALUES (?,?,?,?,?,'OPEN','CREDIT','R1')", UUID.randomUUID(), effectiveBreakKey, 2,
        D.plusDays(2), D.plusDays(2));

    var earlierRows = mapper.readTree(httpGet("/api/v1/breaks?fundId=CREDIT&asOfDate=" + D + "&reconType=R1",
        null, "preparer1", "test-preparer").body()).path("breaks");
    var earlier = java.util.stream.StreamSupport.stream(earlierRows.spliterator(), false)
        .filter(row -> effectiveBreakKey.equals(row.path("breakKey").asText())).findFirst().orElseThrow();
    assertThat(earlier.path("runId").asText()).isEqualTo(correction.id());
    assertThat(earlier.path("episodeNo").asInt()).isEqualTo(1);
    assertThat(earlier.path("status").asText()).isEqualTo("OPEN");
    var ageing = mapper.readTree(httpGet("/api/v1/reports/break-ageing?fundId=CREDIT&asOfDate=" + D
        + "&reconType=R1", null, "preparer1", "test-preparer").body());
    var ageingRows = ageing.isArray() ? ageing : ageing.path("rows");
    var agedEarlier = java.util.stream.StreamSupport.stream(ageingRows.spliterator(), false)
        .filter(row -> effectiveBreakKey.equals(row.path("breakKey").asText())).findFirst().orElseThrow();
    assertThat(agedEarlier.path("episodeNo").asInt()).isEqualTo(1);

    jdbc.update("DELETE FROM break_episode WHERE fund_id='CREDIT' AND recon_type='R1'");
    jdbc.update("UPDATE recon_run SET status='BLOCKED_INCOMPLETE' WHERE id=?", run.id());
    jdbc.update("UPDATE recon_run SET status='BLOCKED_INCOMPLETE' WHERE id=?", correction.id());
    var blockedBreaks = mapper.readTree(httpGet("/api/v1/breaks?fundId=CREDIT&asOfDate=" + D + "&reconType=R1",
        null, "preparer1", "test-preparer").body()).path("breaks");
    assertThat(blockedBreaks).isNotEmpty();
    for (JsonNode row : blockedBreaks) {
      assertThat(row.path("runId").asText()).isEqualTo(correction.id());
      assertThat(row.hasNonNull("episodeNo")).isFalse();
      assertThat(row.hasNonNull("ageBusinessDays")).isFalse();
      assertThat(row.hasNonNull("ageBucket")).isFalse();
      assertThat(row.path("overdueTiming").asBoolean()).isFalse();
    }
    var blockedAgeing = httpGet("/api/v1/reports/break-ageing?fundId=CREDIT&asOfDate=" + D
        + "&reconType=R1", null, "preparer1", "test-preparer");
    assertThat(blockedAgeing.body()).contains(effectiveBreakKey);
  }

  @Test
  void completeTriggerCreatesOneRunWithTriggerInputDigestAndIsConsumedOnce() {
    seedCompleteR1(D);
    String triggerId =
        jdbc.queryForObject(
            "SELECT id::text FROM run_trigger WHERE fund_id='CREDIT' AND recon_type='R1' AND"
                + " as_of_date=? AND kind='COMPLETE'",
            String.class,
            D);
    String digest =
        jdbc.queryForObject(
            "SELECT input_digest FROM run_trigger WHERE id=?::uuid", String.class, triggerId);

    assertThat(runs.consumePending()).isEqualTo(1);
    Map<String, Object> run =
        jdbc.queryForMap(
            "SELECT id,status,input_digest,trigger_id FROM recon_run WHERE trigger_id=?::uuid",
            triggerId);
    assertThat(run.get("status")).isEqualTo("COMPLETE");
    assertThat(run.get("input_digest")).isEqualTo(digest);
    assertThat(run.get("trigger_id").toString()).isEqualTo(triggerId);
    assertThat(
            jdbc.queryForObject(
                "SELECT consumed_at IS NOT NULL FROM run_trigger WHERE id=?::uuid",
                Boolean.class,
                triggerId))
        .isTrue();
    assertThat(runs.consumePending()).isZero();
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM recon_run WHERE trigger_id=?::uuid",
                Integer.class,
                triggerId))
        .isEqualTo(1);
  }

  @Test
  void changedFxSnapshotChangesRunIdForSameMessages() {
    seedCompleteR1(D);
    RunService.RunResult first = runs.createDirect("CREDIT", "R1", D);
    List<ReferenceSnapshots.FxRate> rates =
        jdbc.query(
            "SELECT rate_date,from_ccy,to_ccy,rate FROM fx_rate ORDER BY rate_date,from_ccy",
            (rs, n) ->
                new ReferenceSnapshots.FxRate(
                    rs.getDate(1).toLocalDate(),
                    rs.getString(2),
                    rs.getString(3),
                    rs.getBigDecimal(4)));
    ReferenceSnapshots.FxRate rate = rates.getFirst();
    rates.set(
        0,
        new ReferenceSnapshots.FxRate(
            rate.date(),
            rate.fromCurrency(),
            rate.toCurrency(),
            rate.rate().add(new BigDecimal("0.0001"))));
    snapshots.publishFxRates(rates);
    RunService.RunResult second = runs.createDirect("CREDIT", "R1", D);
    assertThat(second.id()).isNotEqualTo(first.id());
  }

  @Test
  void cutoffRunCopiesMissingSourceIssueThenCompletesWithDifferentId() {
    Fixture internal =
        sendBase("INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "10"));
    Fixture broker =
        sendBase("PB_B", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    clock.set(Instant.parse("2026-12-21T23:00:00Z"));
    ingest.evaluateCutoffs(0);
    String trigger =
        jdbc.queryForObject(
            "SELECT id::text FROM run_trigger WHERE fund_id='CREDIT' AND recon_type='R1' AND"
                + " as_of_date=? AND kind='CUTOFF_INCOMPLETE'",
            String.class,
            D);
    runs.consumePending();
    Map<String, Object> blocked =
        jdbc.queryForMap("SELECT id,status FROM recon_run WHERE trigger_id=?::uuid", trigger);
    assertThat(blocked.get("status")).isEqualTo("BLOCKED_INCOMPLETE");
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM dq_result WHERE run_id=? AND origin='INGEST' AND"
                    + " code='COMPLETENESS' AND severity='BLOCKING' AND"
                    + " details->>'source'='CUST_A'",
                Integer.class,
                blocked.get("id")))
        .isGreaterThan(0);

    clock.set(Instant.parse("2026-12-21T23:05:00Z"));
    sendBase("CUST_A", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    runs.consumePending();
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM recon_run WHERE fund_id='CREDIT' AND recon_type='R1' AND"
                    + " as_of_date=? AND status='COMPLETE'",
                Integer.class,
                D))
        .isEqualTo(1);
    String complete =
        jdbc.queryForObject(
            "SELECT id FROM recon_run WHERE fund_id='CREDIT' AND recon_type='R1' AND as_of_date=?"
                + " AND status='COMPLETE'",
            String.class,
            D);
    assertThat(complete).isNotEqualTo(blocked.get("id"));
  }

  @Test
  void manifestArrivingAfterCutoffProducesDifferentBlockedAndCompleteRunIds() {
    Fixture internal =
        sendRecord("INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "10"));
    Fixture custodian =
        sendRecord("CUST_A", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    Fixture broker =
        sendRecord("PB_B", "HOLDING", "CREDIT", D, null, null, positionPayload("A", "10"));
    clock.set(Instant.parse("2026-12-21T23:00:00Z"));
    ingest.evaluateCutoffs(0);
    runs.consumePending();
    String blockedId =
        jdbc.queryForObject(
            "SELECT id FROM recon_run WHERE fund_id='CREDIT' AND recon_type='R1' AND"
                + " status='BLOCKED_INCOMPLETE'",
            String.class);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM recon_run WHERE id=?", Integer.class, blockedId))
        .isEqualTo(1);

    publishManifest(internal);
    publishManifest(custodian);
    publishManifest(broker);
    runs.consumePending();
    String completeId =
        jdbc.queryForObject(
            "SELECT id FROM recon_run WHERE fund_id='CREDIT' AND recon_type='R1' AND"
                + " status='COMPLETE'",
            String.class);
    assertThat(completeId).isNotEqualTo(blockedId);
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM ingest_issue WHERE code='MANIFEST_MISMATCH' AND status='OPEN'"
                    + " AND details->>'reason'='UNDECLARED_BATCH'",
                Integer.class))
        .isZero();
  }

  @Test
  void activeSetFollowsReplacementCancelAddAndExcludesFork() {
    UUID baseId = UUID.randomUUID();
    Fixture base =
        sendRecord(
            "INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "1"), baseId);
    publishManifest(base, 1, "BASE");
    UUID replaceOneId = UUID.randomUUID();
    Fixture replaceOne =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "REPLACE",
            baseId,
            positionPayload("A", "2"),
            replaceOneId);
    publishManifest(replaceOne, 2, "CORRECTION");
    UUID replaceTwoId = UUID.randomUUID();
    Fixture replaceTwo =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "REPLACE",
            replaceOneId,
            positionPayload("A", "3"),
            replaceTwoId);
    publishManifest(replaceTwo, 3, "CORRECTION");
    ActiveSet chain = activeSets.load("CREDIT", D, List.of("INT_POS"));
    assertThat(chain.positions())
        .extracting(p -> p.sourceRecord().identity().messageId())
        .containsExactly(replaceTwoId);

    UUID cancelId = UUID.randomUUID();
    Fixture cancel =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "CANCEL",
            replaceTwoId,
            mapper.createObjectNode(),
            cancelId);
    publishManifest(cancel, 4, "CORRECTION");
    assertThat(activeSets.load("CREDIT", D, List.of("INT_POS")).positions()).isEmpty();

    UUID addId = UUID.randomUUID();
    Fixture add =
        sendRecord(
            "INT_POS", "POSITION", "CREDIT", D, "ADD", null, positionPayload("B", "4"), addId);
    publishManifest(add, 5, "CORRECTION");
    assertThat(activeSets.load("CREDIT", D, List.of("INT_POS")).positions())
        .extracting(p -> p.sourceRecord().identity().messageId())
        .containsExactly(addId);

    Fixture forkOne =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "REPLACE",
            addId,
            positionPayload("B", "5"),
            UUID.randomUUID());
    publishManifest(forkOne, 6, "CORRECTION");
    Fixture forkTwo =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "REPLACE",
            addId,
            positionPayload("B", "6"),
            UUID.randomUUID());
    publishManifest(forkTwo, 7, "CORRECTION");
    ActiveSet fork = activeSets.load("CREDIT", D, List.of("INT_POS"));
    assertThat(fork.positions())
        .extracting(p -> p.sourceRecord().identity().messageId())
        .containsExactly(baseId);
    assertThat(fork.excludedMessageIds()).contains(forkOne.messageId(), forkTwo.messageId());
    assertThat(fork.blockingIssues())
        .anyMatch(issue -> issue.get("code").equals("CORRECTION_CONFLICT"));
  }

  @Test
  void openMessageConflictIsCopiedToRunAsBlockingIngestDq() {
    List<Fixture> base = seedCompleteR1(D);
    Fixture original = base.getFirst();
    ObjectNode changedPayload = positionPayload("A", "11");
    Fixture changed =
        makeFeed(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            original.batchId(),
            original.messageId(),
            null,
            null,
            changedPayload);
    ingest.acceptFeed(changed.topic(), 0, 2, changed.json());
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM ingest_issue WHERE code='MESSAGE_ID_CONFLICT' AND"
                    + " status='OPEN'",
                Integer.class))
        .isEqualTo(1);
    runs.consumePending();
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM dq_result WHERE code='MESSAGE_ID_CONFLICT' AND"
                    + " origin='INGEST' AND severity='BLOCKING' AND run_id IN (SELECT id FROM"
                    + " recon_run WHERE fund_id='CREDIT' AND recon_type='R1' AND as_of_date=?)",
                Integer.class,
                D))
        .isEqualTo(1);
  }

  @Test
  void reconRunPostIsIdempotentRejectsPendingInputAndRequiresAuthentication() throws Exception {
    String body = "{\"fundId\":\"CREDIT\",\"reconType\":\"R1\",\"asOfDate\":\"2026-12-21\"}";
    assertThat(httpPost("/api/v1/recon-runs", body, null, null).statusCode()).isEqualTo(401);
    var pending = httpPost("/api/v1/recon-runs", body, "preparer1", "test-preparer");
    assertThat(pending.statusCode()).isEqualTo(422);
    assertThat(mapper.readTree(pending.body()).path("code").asText()).isEqualTo("PENDING_INPUT");
    seedCompleteR1(D);
    var created = httpPost("/api/v1/recon-runs", body, "preparer1", "test-preparer");
    assertThat(created.statusCode()).isEqualTo(201);
    assertThat(created.headers().firstValue("Location")).isPresent();
    assertThat(httpPost("/api/v1/recon-runs", body, "preparer1", "test-preparer").statusCode())
        .isEqualTo(200);
  }

  @Test
  void transitionHttpContractRejectsMissingStaleWrongRoleAndSystemAction() throws Exception {
    LocalDate date = D;
    String runId = "b".repeat(64);
    Map<String, String> refs = snapshots.current();
    jdbc.update(
        "INSERT INTO"
            + " recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
            + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,"
            + "matcher_build_id,input_digest,git_commit)"
            + " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        runId,
        "CREDIT",
        "R1",
        date,
        "COMPLETE",
        refs.get("SECURITY_XREF"),
        refs.get("FX"),
        refs.get("CALENDAR"),
        refs.get("EXPECTED_SOURCES"),
        refs.get("MATCH_RULES"),
        buildInfo.matcherBuildId(),
        "c".repeat(64),
        buildInfo.gitCommit());
    UUID closeId = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (?,?,?,?)",
        closeId,
        "CREDIT",
        "R1",
        date);
    jdbc.update(
        "INSERT INTO close_version(id,close_id,version_no,run_id,status) VALUES (?,?,?,?,?)",
        UUID.randomUUID(),
        closeId,
        1,
        runId,
        "OPEN");

    var beforeClose = httpGet("/api/v1/closes/" + closeId, null, "preparer1", "test-preparer");
    assertThat(beforeClose.statusCode()).isEqualTo(200);
    String originalEtag = beforeClose.headers().firstValue("ETag").orElseThrow();
    String transitionPath = "/api/v1/closes/" + closeId + "/transitions";
    String prepare = "{\"versionNo\":1,\"action\":\"PREPARE\",\"comment\":\"HTTP contract\"}";
    long auditBefore = jdbc.queryForObject("SELECT count(*) FROM audit_event", Long.class);
    long outboxBefore = jdbc.queryForObject("SELECT count(*) FROM outbox", Long.class);

    var missing = httpPost(transitionPath, prepare, "preparer1", "test-preparer", null);
    assertThat(missing.statusCode()).isEqualTo(400);
    var stale = httpPost(transitionPath, prepare, "preparer1", "test-preparer", "\"1\"");
    assertThat(stale.statusCode()).isEqualTo(412);
    var wrongRole = httpPost(transitionPath, prepare, "reviewer1", "test-reviewer", originalEtag);
    assertThat(wrongRole.statusCode()).isEqualTo(403);
    assertThat(mapper.readTree(wrongRole.body()).path("refusal").asText())
        .isEqualTo("ROLE_NOT_PERMITTED");
    var systemAction =
        httpPost(
            transitionPath,
            "{\"versionNo\":1,\"action\":\"LOCK\",\"comment\":\"HTTP contract\"}",
            "approver1",
            "test-approver",
            originalEtag);
    assertThat(systemAction.statusCode()).isEqualTo(403);

    var afterClose = httpGet("/api/v1/closes/" + closeId, null, "preparer1", "test-preparer");
    assertThat(afterClose.statusCode()).isEqualTo(200);
    assertThat(mapper.readTree(afterClose.body()).path("status").asText()).isEqualTo("OPEN");
    assertThat(afterClose.headers().firstValue("ETag").orElseThrow()).isEqualTo(originalEtag);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_event", Long.class))
        .isEqualTo(auditBefore);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox", Long.class))
        .isEqualTo(outboxBefore);
  }

  @Test
  void breakAgeingCloseEtagCsvAndOpenApiReadPathsWork() throws Exception {
    LocalDate date = LocalDate.parse("2026-12-28");
    clock.set(Instant.parse("2026-12-28T12:00:00Z"));
    String runId = "c".repeat(64);
    Map<String, String> refs = snapshots.current();
    jdbc.update(
        "INSERT INTO"
            + " recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
            + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,"
            + "matcher_build_id,input_digest,git_commit)"
            + " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        runId,
        "CREDIT",
        "R1",
        date,
        "COMPLETE",
        refs.get("SECURITY_XREF"),
        refs.get("FX"),
        refs.get("CALENDAR"),
        refs.get("EXPECTED_SOURCES"),
        refs.get("MATCH_RULES"),
        buildInfo.matcherBuildId(),
        "d".repeat(64),
        buildInfo.gitCommit());
    UUID closeId = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (?,?,?,?)",
        closeId,
        "CREDIT",
        "R1",
        date);
    jdbc.update(
        "INSERT INTO close_version(id,close_id,version_no,run_id,status) VALUES (?,?,?,?,?)",
        UUID.randomUUID(),
        closeId,
        1,
        runId,
        "OPEN");
    UUID breakId = UUID.randomUUID();
    String breakKey = "e".repeat(64);
    jdbc.update(
        "INSERT INTO"
            + " break(id,run_id,break_key,reason_code,fund_id,recon_type,as_of_date,account_id,security_or_ref,details)"
            + " VALUES (?,?,?,?,?,?,?,?,?,CAST(? AS jsonb))",
        breakId,
        runId,
        breakKey,
        "MISSING_EXTERNAL",
        "CREDIT",
        "R1",
        date,
        "ACC1",
        VALID_ISIN,
        "{\"kind\":\"R1.MISSING_EXTERNAL\"}");
    UUID episodeId = UUID.randomUUID();
    jdbc.update(
        "INSERT INTO"
            + " break_episode(id,break_key,episode_no,first_seen,last_seen,status,fund_id,recon_type)"
            + " VALUES (?,?,?,?,?,?,?,?)",
        episodeId,
        breakKey,
        1,
        LocalDate.parse("2026-12-24"),
        date,
        "OPEN",
        "CREDIT",
        "R1");

    var breaks =
        httpGet(
            "/api/v1/breaks?fundId=CREDIT&asOfDate=2026-12-28&reconType=R1",
            null,
            "preparer1",
            "test-preparer");
    assertThat(breaks.statusCode()).isEqualTo(200);
    JsonNode breaksBody = mapper.readTree(breaks.body());
    JsonNode breakJson = breaksBody.path("breaks").get(0);
    assertThat(breaksBody.path("carriedItems").isArray()).isTrue();
    assertThat(breakJson.path("details").path("kind").asText()).isEqualTo("R1.MISSING_EXTERNAL");
    dev.closerecon.service.BreakDetailsSchemaAssertions.assertValid(breakJson.path("details"));
    assertThat(breakJson.path("ageBusinessDays").asInt()).isEqualTo(1);
    assertThat(breakJson.path("ageBucket").asText()).isEqualTo("0-1");
    var close = httpGet("/api/v1/closes/" + closeId, null, "preparer1", "test-preparer");
    assertThat(close.statusCode()).isEqualTo(200);
    assertThat(close.headers().firstValue("ETag").orElseThrow()).isEqualTo("\"0\"");
    var csv =
        httpGet(
            "/api/v1/reports/break-ageing?fundId=CREDIT&asOfDate=2026-12-28&reconType=R1",
            "text/csv",
            "preparer1",
            "test-preparer");
    assertThat(csv.statusCode()).isEqualTo(200);
    assertThat(csv.headers().firstValue("Content-Type").orElseThrow()).contains("text/csv");
    assertThat(csv.body())
        .contains(
            "fundId,reconType,asOfDate,type,breakKey,reasonCode,ageBusinessDays,ageBucket,episodeNo,commentary");
    assertThat(
            httpGet("/api/v1/recon-runs/" + "f".repeat(64), null, "preparer1", "test-preparer")
                .statusCode())
        .isEqualTo(404);
    var apiDocs = httpGet("/v3/api-docs", null);
    assertThat(apiDocs.statusCode()).isEqualTo(200);
    JsonNode paths = mapper.readTree(apiDocs.body()).path("paths");
    assertThat(paths.has("/api/v1/recon-runs/{id}")).isTrue();
    assertThat(paths.has("/api/v1/dq-results")).isTrue();
    assertThat(paths.has("/api/v1/breaks")).isTrue();
    assertThat(paths.has("/api/v1/post-close-exceptions")).isTrue();
    assertThat(paths.has("/api/v1/post-close-exceptions/{id}/disposition")).isTrue();
    assertThat(paths.has("/api/v1/closes/{id}/audit/verify")).isTrue();
    assertThat(paths.has("/api/v1/reports/close-status")).isTrue();
    var comment =
        httpPost(
            "/api/v1/episodes/" + episodeId + "/commentary",
            "{\"comment\":\"reviewed\",\"asOfDate\":\"2026-12-28\"}",
            "preparer1",
            "test-preparer");
    assertThat(comment.statusCode()).isEqualTo(201);
  }

  @Test
  void literalScopeClearDoesNotClearLikeWildcardLookalike() {
    UUID originalId = UUID.randomUUID();
    Fixture orphan =
        sendRecord(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            "REPLACE",
            originalId,
            positionPayload("A", "2"),
            UUID.randomUUID());
    String exactScope = "INT_POS|CREDIT|" + D;
    String lookalike = "INTXPOS|CREDIT|" + D;
    assertThat(
            jdbc.queryForObject(
                "SELECT count(*) FROM ingest_issue WHERE code='ORPHAN_CORRECTION' AND scope_key=?",
                Integer.class,
                exactScope))
        .isEqualTo(1);
    jdbc.update(
        "INSERT INTO"
            + " ingest_issue(id,code,severity,source_id,fund_id,as_of_date,scope_key,message_ids,details,status)"
            + " VALUES (?,?,?,?,?,?,?,?::jsonb,?::jsonb,'OPEN')",
        UUID.randomUUID(),
        "ORPHAN_CORRECTION",
        "BLOCKING",
        "INT_POS",
        "CREDIT",
        D,
        lookalike,
        "[]",
        "{}");
    Fixture base =
        sendRecord(
            "INT_POS", "POSITION", "CREDIT", D, null, null, positionPayload("A", "1"), originalId);
    assertThat(
            jdbc.queryForObject(
                "SELECT status FROM ingest_issue WHERE code='ORPHAN_CORRECTION' AND scope_key=?",
                String.class,
                exactScope))
        .isEqualTo("CLEARED");
    assertThat(
            jdbc.queryForObject(
                "SELECT status FROM ingest_issue WHERE code='ORPHAN_CORRECTION' AND scope_key=?",
                String.class,
                lookalike))
        .isEqualTo("OPEN");
  }

  private void assertMutationRejected(String sql) {
    assertThatThrownBy(() -> jdbc.execute(sql)).isInstanceOf(RuntimeException.class);
  }

  private String basicAuth(String username, String password) {
    String token =
        java.util.Base64.getEncoder()
            .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    return "Basic " + token;
  }

  private java.net.http.HttpResponse<String> httpGet(String path, String accept) throws Exception {
    return httpGet(path, accept, null, null);
  }

  private java.net.http.HttpResponse<String> httpGet(
      String path, String accept, String username, String password) throws Exception {
    var builder =
        java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://localhost:" + port + path))
            .GET();
    if (accept != null) builder.header("Accept", accept);
    if (username != null) builder.header("Authorization", basicAuth(username, password));
    return java.net.http.HttpClient.newHttpClient()
        .send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
  }

  private java.net.http.HttpResponse<String> httpPost(
      String path, String body, String username, String password) throws Exception {
    var builder =
        java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://localhost:" + port + path))
            .header("Content-Type", "application/json")
            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body));
    if (username != null) builder.header("Authorization", basicAuth(username, password));
    return java.net.http.HttpClient.newHttpClient()
        .send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
  }

  private java.net.http.HttpResponse<String> httpPost(
      String path, String body, String username, String password, String ifMatch) throws Exception {
    var builder =
        java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://localhost:" + port + path))
            .header("Content-Type", "application/json")
            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body));
    if (username != null) builder.header("Authorization", basicAuth(username, password));
    if (ifMatch != null) builder.header("If-Match", ifMatch);
    return java.net.http.HttpClient.newHttpClient()
        .send(builder.build(), java.net.http.HttpResponse.BodyHandlers.ofString());
  }

  private Map<String, Integer> snapshotCounts() {
    return jdbc.query(
        "SELECT kind,count(*) FROM reference_snapshot GROUP BY kind",
        rs -> {
          Map<String, Integer> counts = new java.util.TreeMap<>();
          while (rs.next()) counts.put(rs.getString(1), rs.getInt(2));
          return counts;
        });
  }

  private List<Fixture> seedCompleteR1(LocalDate date) {
    return List.of(
        sendBase("INT_POS", "POSITION", "CREDIT", date, null, null, positionPayload("A", "10")),
        sendBase("CUST_A", "HOLDING", "CREDIT", date, null, null, positionPayload("A", "10")),
        sendBase("PB_B", "HOLDING", "CREDIT", date, null, null, positionPayload("A", "10")));
  }

  private Fixture sendBase(
      String source,
      String type,
      String fund,
      LocalDate date,
      String action,
      UUID corrects,
      ObjectNode payload) {
    Fixture fixture = sendRecord(source, type, fund, date, action, corrects, payload);
    publishManifest(fixture, 1, "BASE");
    return fixture;
  }

  private Fixture sendRecord(
      String source,
      String type,
      String fund,
      LocalDate date,
      String action,
      UUID corrects,
      ObjectNode payload) {
    return sendRecord(source, type, fund, date, action, corrects, payload, UUID.randomUUID());
  }

  private Fixture sendRecord(
      String source,
      String type,
      String fund,
      LocalDate date,
      String action,
      UUID corrects,
      ObjectNode payload,
      UUID messageId) {
    Fixture fixture =
        makeFeed(source, type, fund, date, UUID.randomUUID(), messageId, action, corrects, payload);
    ingest.acceptFeed(fixture.topic(), 0, 1, fixture.json());
    return fixture;
  }

  private Fixture makeFeed(
      String source,
      String type,
      String fund,
      LocalDate date,
      UUID batchId,
      UUID messageId,
      String action,
      UUID corrects,
      ObjectNode payload) {
    ObjectNode root = mapper.createObjectNode();
    root.put("schema_version", 1);
    root.put("message_id", messageId.toString());
    root.put("source_id", source);
    root.put("record_type", type);
    root.put("fund_id", fund);
    root.put("as_of_date", date.toString());
    root.put("batch_id", batchId.toString());
    if (action == null) root.putNull("action");
    else root.put("action", action);
    if (corrects == null) root.putNull("corrects");
    else root.put("corrects", corrects.toString());
    root.put("produced_at", date + "T12:00:00Z");
    root.set("payload", payload);
    String topic = topic(source);
    return new Fixture(
        source, type, fund, date, batchId, messageId, topic, payload.deepCopy(), write(root));
  }

  private void publishManifest(Fixture f) {
    publishManifest(f, 1, "BASE");
  }

  private void publishManifest(Fixture f, int sequence, String kind) {
    String payloadHash = ContentHash.sha256(CanonicalJson.canonicalize(f.payload()));
    String contentHash =
        ContentHash.batch(
            List.of(new ContentHash.MessageDigestRow(f.messageId().toString(), payloadHash)));
    ObjectNode manifest = mapper.createObjectNode();
    manifest.put("schema_version", 1);
    manifest.put("batch_id", f.batchId().toString());
    manifest.put("source_id", f.source());
    manifest.put("fund_id", f.fund());
    manifest.put("as_of_date", f.date().toString());
    manifest.put("batch_seq", sequence);
    manifest.put("batch_kind", kind);
    manifest.put("record_count", 1);
    manifest.put("content_hash", contentHash);
    manifest.put("produced_at", f.date() + "T12:00:00Z");
    ingest.acceptManifest(write(manifest));
  }

  private String topic(String source) {
    return switch (source) {
      case "INT_POS" -> "recon.internal.positions.v1";
      case "INT_TRD" -> "recon.internal.trades.v1";
      case "INT_CASH" -> "recon.internal.cash.v1";
      case "INT_IBOR" -> "recon.internal.ibor.v1";
      case "ABOR" -> "recon.abor.v1";
      case "CUST_A", "CUST_B" -> "recon.custodian.statements.v1";
      default -> "recon.pb.statements.v1";
    };
  }

  private ObjectNode positionPayload(String account, String quantity) {
    ObjectNode payload = mapper.createObjectNode();
    payload.put("account_id", account);
    payload.put("security_id", VALID_ISIN);
    payload.put("currency", "USD");
    payload.put("quantity", new BigDecimal(quantity));
    payload.put("price", new BigDecimal("10"));
    return payload;
  }

  private ObjectNode lotPayload(String security, String lotId, String quantity, String unitCost) {
    ObjectNode payload = mapper.createObjectNode();
    payload.put("account_id", "ACC1");
    payload.put("security_id", security);
    payload.put("currency", "USD");
    payload.put("lot_id", lotId);
    payload.put("open_trade_date", D.minusDays(1).toString());
    payload.put("open_seq", 1);
    payload.put("open_qty", new BigDecimal(quantity));
    payload.put("unit_cost", new BigDecimal(unitCost));
    payload.put("remaining_qty", new BigDecimal(quantity));
    payload.put("relieved_qty_today", BigDecimal.ZERO);
    payload.put("status", "OPEN");
    return payload;
  }

  private ObjectNode tradePayload() {
    ObjectNode payload = mapper.createObjectNode();
    payload.put("account_id", "ACC1");
    payload.put("security_id", "ZZ0000000016");
    payload.put("currency", "USD");
    payload.put("trade_id", "R5-TRADE");
    payload.put("block_id", "R5-BLOCK");
    payload.put("side", "BUY");
    payload.put("trade_date", D.toString());
    payload.put("settlement_date", D.plusDays(2).toString());
    payload.put("quantity", 1);
    payload.put("price", 5);
    payload.put("settlement_cash", 5);
    return payload;
  }

  private ObjectNode iborValuationPayload(String security) {
    ObjectNode payload = mapper.createObjectNode();
    payload.put("account_id", "ACC1");
    payload.put("security_id", security);
    payload.put("currency", "USD");
    payload.put("price", 10);
    payload.put("price_source", "INT_CLOSE");
    payload.put("price_time", D + "T20:30:00Z");
    payload.put("fx_to_usd", 1);
    payload.put("accrued_interest", 0);
    payload.put("day_count", "30/360");
    return payload;
  }

  private ObjectNode aborPositionPayload(String security) {
    ObjectNode payload = mapper.createObjectNode();
    payload.put("account_id", "ACC1");
    payload.put("security_id", security);
    payload.put("currency", "USD");
    payload.put("quantity", 10);
    payload.put("book_cost", 100);
    payload.put("price", 10);
    payload.put("price_source", "ABOR_CLOSE");
    payload.put("price_time", D + "T20:30:00Z");
    payload.put("fx_to_usd", 1);
    payload.put("accrued_interest", 0);
    payload.put("day_count", "30/360");
    return payload;
  }

  private String write(Object value) {
    try {
      return mapper.writeValueAsString(value);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private void copyBuildInput(
      Path sourceCore, Path destinationCore, boolean crlf, boolean changeByte) throws IOException {
    Path sourceMain = sourceCore.resolve("src/main");
    try (var paths = Files.walk(sourceMain)) {
      for (Path source : paths.toList()) {
        Path destination =
            destinationCore.resolve("src/main").resolve(sourceMain.relativize(source));
        if (Files.isDirectory(source)) Files.createDirectories(destination);
        else {
          Files.createDirectories(destination.getParent());
          byte[] bytes = Files.readAllBytes(source);
          if (crlf) {
            String text =
                new String(bytes, StandardCharsets.UTF_8)
                    .replace("\r\n", "\n")
                    .replace("\n", "\r\n");
            bytes = text.getBytes(StandardCharsets.UTF_8);
          }
          if (changeByte && source.getFileName().toString().equals("EnvelopeRules.java")) {
            bytes =
                (new String(bytes, StandardCharsets.UTF_8) + "\n// changed byte\n")
                    .getBytes(StandardCharsets.UTF_8);
          }
          Files.write(destination, bytes);
        }
      }
    }
    Files.createDirectories(destinationCore);
    Files.copy(sourceCore.resolve("pom.xml"), destinationCore.resolve("pom.xml"));
  }

  private String runBuildId(Path script, Path root) throws Exception {
    Path output = root.resolve("crw-core/target/classes/build-id.properties");
    Path java =
        Path.of(
            System.getProperty("java.home"),
            "bin",
            System.getProperty("os.name").toLowerCase().contains("win") ? "java.exe" : "java");
    Process process =
        new ProcessBuilder(
                java.toString(),
                script.toString(),
                "--root",
                root.toString(),
                "--output",
                output.toString())
            .redirectErrorStream(true)
            .start();
    String result =
        new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
    assertThat(process.waitFor()).isZero();
    assertThat(Files.readString(output)).contains("matcher.build.id=" + result);
    return result;
  }

  private record Fixture(
      String source,
      String recordType,
      String fund,
      LocalDate date,
      UUID batchId,
      UUID messageId,
      String topic,
      ObjectNode payload,
      String json) {}
}
