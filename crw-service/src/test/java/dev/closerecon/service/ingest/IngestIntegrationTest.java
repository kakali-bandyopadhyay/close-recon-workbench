package dev.closerecon.service.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.service.TestDb;
import dev.closerecon.service.TestcontainersConfiguration;
import dev.closerecon.service.runs.ActiveSetLoader;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest(
    properties = {"spring.kafka.listener.auto-startup=false", "crw.scheduling.enabled=false"})
@ActiveProfiles("test")
@Import({TestcontainersConfiguration.class, IngestIntegrationTest.ClockConfig.class})
@Testcontainers(disabledWithoutDocker = true)
class IngestIntegrationTest {
  /**
   * Settable clock (review fix): a Mockito Clock mock is unsafe while Kafka listener threads call
   * it during stubbing.
   */
  static final class MutableClock extends Clock {
    private volatile Instant now = Instant.parse("2027-01-04T12:00:00Z");
    private final ZoneId zone;

    MutableClock() {
      this(ZoneOffset.UTC);
    }

    private MutableClock(ZoneId zone) {
      this.zone = zone;
    }

    void set(Instant instant) {
      this.now = instant;
    }

    @Override
    public ZoneId getZone() {
      return zone;
    }

    @Override
    public Clock withZone(ZoneId z) {
      MutableClock c = new MutableClock(z);
      c.now = this.now;
      return c;
    }

    @Override
    public Instant instant() {
      return now;
    }
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class ClockConfig {
    @Bean
    @Primary
    MutableClock testClock() {
      return new MutableClock();
    }
  }

  private static final LocalDate D = LocalDate.parse("2027-01-04");
  @Autowired IngestStateService ingest;
  @Autowired ActiveSetLoader activeSetLoader;
  @Autowired IngestStatusQuery status;
  @Autowired JdbcTemplate jdbc;
  @Autowired org.springframework.transaction.PlatformTransactionManager transactionManager;
  @Autowired ObjectMapper mapper;
  @Autowired KafkaTemplate<String, String> kafka;
  @Autowired KafkaContainer kafkaContainer;
  @Autowired MutableClock clock;
  @Autowired KafkaListenerEndpointRegistry listenerRegistry;
  @Autowired io.micrometer.core.instrument.MeterRegistry meters;

  @BeforeEach
  void clean() {
    stopListenersAndAwait();
    awaitNoActiveDatabaseTransactions();
    clock.set(Instant.parse("2027-01-04T12:00:00Z"));
    TestDb.reset(jdbc, transactionManager);
  }

  @AfterEach
  void stopListeners() {
    stopListenersAndAwait();
  }

  private void stopListenersAndAwait() {
    CountDownLatch stopped = new CountDownLatch(1);
    listenerRegistry.stop(stopped::countDown);
    try {
      assertThat(stopped.await(30, TimeUnit.SECONDS))
          .as("Kafka listener containers stop before database cleanup")
          .isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted while stopping Kafka listener containers", e);
    }
  }

  private void awaitNoActiveDatabaseTransactions() {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    String sql =
        "select count(*) from pg_stat_activity where datname=current_database() and"
            + " pid<>pg_backend_pid() and xact_start is not null";
    while (System.nanoTime() < deadline) {
      if (jdbc.queryForObject(sql, Integer.class) == 0) return;
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new AssertionError(
            "Interrupted while waiting for database transactions to finish", e);
      }
    }
    assertThat(jdbc.queryForObject(sql, Integer.class))
        .as("database transactions finish before test cleanup")
        .isZero();
  }

  private void startListeners() {
    listenerRegistry
        .getListenerContainers()
        .forEach(
            container -> {
              if (!container.isRunning()) container.start();
            });
  }

  @Test
  void oneRecordEvaluatesItsSharedSourceOnce() {
    var counter = meters.counter("crw.ingest.source.evaluations", "source", "INT_POS");
    double before = counter.count();
    Fixture position = feed("INT_POS", "POSITION", "EQUITY_LS", D, UUID.randomUUID(), null, null,
        positionPayload("COUNT", 1));
    ingest.acceptFeed(position.topic, 0, 1, position.json);
    assertThat(counter.count() - before).isEqualTo(1.0);
  }

  @Test
  void happyPathManifestBeforeRecordsAndRedeliveryAreIdempotent() throws Exception {
    Fixture trade =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            "EQUITY_LS",
            D,
            UUID.randomUUID(),
            null,
            null,
            tradePayload());
    Fixture confirm =
        feed(
            "PB_A", "TRADE_CONFIRM", "EQUITY_LS", D, UUID.randomUUID(), null, null, tradePayload());
    ingest.acceptManifest(manifest(trade, "BASE", 1, List.of(trade)));
    ingest.acceptManifest(manifest(confirm, "BASE", 1, List.of(confirm)));
    assertThat(jdbc.queryForObject("select count(*) from run_trigger", Integer.class)).isZero();
    ingest.acceptFeed(trade.topic, 0, 1, trade.json);
    ingest.acceptFeed(confirm.topic, 1, 1, confirm.json);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from batch_manifest where status='COMPLETE'", Integer.class))
        .isEqualTo(2);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where fund_id='EQUITY_LS' and recon_type='R3' and"
                    + " kind='COMPLETE'",
                Integer.class))
        .isEqualTo(1);
    ingest.acceptFeed(trade.topic, 0, 1, trade.json);
    ingest.acceptFeed(confirm.topic, 1, 1, confirm.json);
    ingest.acceptManifest(manifest(trade, "BASE", 1, List.of(trade)));
    assertThat(jdbc.queryForObject("select count(*) from staging_trade", Integer.class))
        .isEqualTo(2);
    assertThat(jdbc.queryForObject("select count(*) from ingest_message", Integer.class))
        .isEqualTo(2);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where kind='COMPLETE'", Integer.class))
        .isEqualTo(1);
  }

  @Test
  void sameMessageIdPayloadAndEnvelopeIdentityDetermineDuplicateOrConflict() {
    UUID id = UUID.randomUUID(), batch = UUID.randomUUID();
    Fixture first =
        feed(id, "INT_POS", "POSITION", "CREDIT", D, batch, null, null, positionPayload("A", 10));
    ingest.acceptFeed(first.topic, 0, 1, first.json);
    Fixture restamped =
        feed(id, "INT_POS", "POSITION", "CREDIT", D, batch, null, null, positionPayload("A", 10));
    ingest.acceptFeed(restamped.topic, 0, 2, restamped.json);
    Fixture changedAction =
        feed(id, "INT_POS", "POSITION", "CREDIT", D, batch, "ADD", null, positionPayload("A", 10));
    ingest.acceptFeed(changedAction.topic, 0, 3, changedAction.json);
    Fixture changedBatch =
        feed(
            id,
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            positionPayload("A", 10));
    ingest.acceptFeed(changedBatch.topic, 0, 4, changedBatch.json);
    Fixture changedPayload =
        feed(id, "INT_POS", "POSITION", "CREDIT", D, batch, null, null, positionPayload("A", 11));
    ingest.acceptFeed(changedPayload.topic, 0, 5, changedPayload.json);
    assertThat(jdbc.queryForObject("select count(*) from staging_position", Integer.class))
        .isEqualTo(1);
    assertThat(jdbc.queryForObject("select count(*) from message_conflict", Integer.class))
        .isEqualTo(3);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='MESSAGE_ID_CONFLICT' and"
                    + " status='OPEN'",
                Integer.class))
        .isEqualTo(1);
  }

  @Test
  void invalidMessagesRouteToDltAndListenerContinues() throws Exception {
    startListeners();
    String badVersion =
        feed(
                UUID.randomUUID(),
                "INT_TRD",
                "TRADE_ALLOCATION",
                "EQUITY_LS",
                D,
                UUID.randomUUID(),
                null,
                null,
                tradePayload())
            .json
            .replace("\"payload\":{", "\"payload\":{\"trade_time\":\"2027-01-04T12:00:00Z\",");
    String wrongSource =
        feed(
                UUID.randomUUID(),
                "PB_A",
                "HOLDING",
                "EQUITY_LS",
                D,
                UUID.randomUUID(),
                null,
                null,
                positionPayload("P", 1))
            .json;
    String malformed = "{not-json";
    try (KafkaConsumer<String, String> c = dltConsumer()) {
      c.subscribe(
          List.of(
              "recon.internal.positions.v1.DLT",
              "recon.internal.trades.v1.DLT",
              "recon.custodian.statements.v1.DLT",
              "recon.internal.ibor.v1.DLT",
              "recon.abor.v1.DLT"));
      c.poll(java.time.Duration.ofMillis(500));
      c.seekToEnd(c.assignment());
      c.poll(java.time.Duration.ofMillis(100));
      kafka.send("recon.internal.positions.v1", "bad-json", malformed).join();
      kafka.send("recon.internal.trades.v1", "bad-schema", badVersion).join();
      kafka.send("recon.custodian.statements.v1", "bad-source", wrongSource).join();
      ObjectNode badIbor = mapper.createObjectNode();
      badIbor.put("account_id", "A"); badIbor.put("security_id", "S1"); badIbor.put("currency", "USD");
      badIbor.put("lot_id", "L1"); badIbor.put("open_trade_date", "2026-12-23");
      badIbor.put("open_seq", 1); badIbor.put("open_qty", 1); badIbor.put("unit_cost", 1);
      badIbor.put("remaining_qty", 1); badIbor.put("relieved_qty_today", 0); badIbor.put("status", "UNKNOWN");
      Fixture badIborFeed = feed("INT_IBOR", "IBOR_LOT", "CREDIT", D, UUID.randomUUID(), null, null, badIbor);
      kafka.send(badIborFeed.topic, badIborFeed.messageId(), badIborFeed.json).join();
      ObjectNode badAbor = mapper.createObjectNode();
      badAbor.put("account_id", "A"); badAbor.put("security_id", "AB-S1"); badAbor.put("currency", "USD");
      badAbor.put("quantity", 1); badAbor.put("book_cost", 1); badAbor.put("day_count", "ACT/400");
      Fixture badAborFeed = feed("ABOR", "ABOR_POSITION", "CREDIT", D, UUID.randomUUID(), null, null, badAbor);
      kafka.send(badAborFeed.topic, badAborFeed.messageId(), badAborFeed.json).join();
      Fixture valid =
          feed(
              "INT_POS",
              "POSITION",
              "CREDIT",
              D,
              UUID.randomUUID(),
              null,
              null,
              positionPayload("AFTER", 3));
      kafka.send(valid.topic, valid.messageId(), valid.json).join();
      List<String> dlts = pollDlt(c, 5, java.time.Duration.ofSeconds(30));
      assertThat(dlts).hasSize(5);
      assertThat(dlts).anyMatch(x -> x.contains("not-json"));
      assertThat(dlts).anyMatch(x -> x.contains("trade_time"));
      assertThat(dlts).anyMatch(x -> x.contains("PB_A"));
      assertThat(dlts).anyMatch(x -> x.contains("UNKNOWN"));
      assertThat(dlts).anyMatch(x -> x.contains("ACT/400"));
      List<String> additionalDlts = pollDlt(c, 1, java.time.Duration.ofSeconds(5));
      assertThat(additionalDlts).isEmpty();
      awaitSql(
          "select count(*) from staging_position where account_id='AFTER'",
          1,
          java.time.Duration.ofSeconds(30));
    }
  }

  @Test
  void iborAndAborRecordsAreAcceptedAndStaged() {
    ObjectNode lot = mapper.createObjectNode();
    lot.put("account_id", "A"); lot.put("security_id", "S1"); lot.put("currency", "USD");
    lot.put("lot_id", "L1"); lot.put("open_trade_date", "2026-12-23"); lot.put("open_seq", 1);
    lot.put("open_qty", 10); lot.put("unit_cost", -1); lot.put("remaining_qty", 10);
    lot.put("relieved_qty_today", 0); lot.put("status", "OPEN");
    Fixture iborLot = feed("INT_IBOR", "IBOR_LOT", "CREDIT", D, UUID.randomUUID(), null, null, lot);
    ingest.acceptFeed(iborLot.topic, 0, 201, iborLot.json);
    ObjectNode valuation = mapper.createObjectNode();
    valuation.put("account_id", "A"); valuation.put("security_id", "S1"); valuation.put("currency", "USD");
    valuation.put("price", 0); valuation.put("price_source", "TEST"); valuation.put("fx_to_usd", 1);
    Fixture iborVal = feed("INT_IBOR", "IBOR_VALUATION", "CREDIT", D, UUID.randomUUID(), null, null, valuation);
    ingest.acceptFeed(iborVal.topic, 0, 202, iborVal.json);
    ObjectNode aborPosition = mapper.createObjectNode();
    aborPosition.put("account_id", "A"); aborPosition.put("security_id", "AB-S1");
    aborPosition.put("currency", "USD"); aborPosition.put("quantity", 10); aborPosition.put("book_cost", 20);
    Fixture aborPos = feed("ABOR", "ABOR_POSITION", "CREDIT", D, UUID.randomUUID(), null, null, aborPosition);
    ingest.acceptFeed(aborPos.topic, 0, 203, aborPos.json);
    ObjectNode aborLot = lot.deepCopy(); aborLot.put("security_id", "AB-S1");
    Fixture aborLotFeed = feed("ABOR", "ABOR_LOT", "CREDIT", D, UUID.randomUUID(), null, null, aborLot);
    ingest.acceptFeed(aborLotFeed.topic, 0, 204, aborLotFeed.json);
    assertThat(jdbc.queryForObject("select count(*) from staging_ibor_lot", Integer.class)).isEqualTo(1);
    assertThat(jdbc.queryForObject("select count(*) from staging_ibor_valuation", Integer.class)).isEqualTo(1);
    assertThat(jdbc.queryForObject("select count(*) from staging_abor_position", Integer.class)).isEqualTo(1);
    assertThat(jdbc.queryForObject("select count(*) from staging_abor_lot", Integer.class)).isEqualTo(1);
  }

  @Test
  void newBookSourcesTrackDuplicatesConflictsAndReplaceCorrections() {
    List<String[]> sources = List.of(
        new String[] {"INT_IBOR", "IBOR_VALUATION", "staging_ibor_valuation"},
        new String[] {"ABOR", "ABOR_POSITION", "staging_abor_position"});
    for (String[] source : sources) {
      String sourceId = source[0], recordType = source[1], table = source[2];
      UUID id = UUID.randomUUID(), batch = UUID.randomUUID();
      ObjectNode initial = mapper.createObjectNode();
      initial.put("account_id", "A");
      initial.put("security_id", "S1");
      initial.put("currency", "USD");
      if (recordType.equals("IBOR_VALUATION")) initial.put("price", 10);
      else { initial.put("quantity", 10); initial.put("book_cost", 100); }
      Fixture original = feed(id, sourceId, recordType, "CREDIT", D, batch, null, null, initial);
      ingest.acceptFeed(original.topic, 0, 301, original.json);
      ingest.acceptFeed(original.topic, 0, 302, original.json);
      ObjectNode changed = initial.deepCopy();
      changed.put(recordType.equals("IBOR_VALUATION") ? "price" : "book_cost", 11);
      Fixture conflict = feed(id, sourceId, recordType, "CREDIT", D, batch, null, null, changed);
      ingest.acceptFeed(conflict.topic, 0, 303, conflict.json);
      assertThat(jdbc.queryForObject("select count(*) from " + table, Integer.class)).isEqualTo(1);
      Fixture replacement = feed(UUID.randomUUID(), sourceId, recordType, "CREDIT", D,
          UUID.randomUUID(), "REPLACE", id, changed);
      ingest.acceptFeed(replacement.topic, 0, 304, replacement.json);
      assertThat(jdbc.queryForObject("select count(*) from " + table, Integer.class)).isEqualTo(2);
      assertThat(jdbc.queryForObject("select count(*) from message_conflict where source_id=?", Integer.class, sourceId))
          .isEqualTo(1);
      assertThat(jdbc.queryForObject("select count(*) from message_correction where source_id=?", Integer.class, sourceId))
          .isEqualTo(1);
    }
  }

  @Test
  void intTradeSchemaV2AcceptsOptionalTradeTimeAndLotReference() {
    Fixture base = feed("INT_TRD", "TRADE_ALLOCATION", "CREDIT", D, UUID.randomUUID(), null, null,
        tradePayload());
    String v2 = base.json
        .replace("\"schema_version\":1", "\"schema_version\":2")
        .replace("\"payload\":{", "\"payload\":{\"trade_time\":\"2027-01-04T15:00:00Z\",\"lot_ref\":\"LOT-1\",");
    ingest.acceptFeed(base.topic, 0, 350, v2);
    java.sql.Timestamp tradeTime = jdbc.queryForObject(
        "select trade_time from staging_trade where message_id=?", java.sql.Timestamp.class, base.id);
    assertThat(tradeTime.toInstant()).isEqualTo(Instant.parse("2027-01-04T15:00:00Z"));
    assertThat(jdbc.queryForObject(
        "select lot_ref from staging_trade where message_id=?", String.class, base.id)).isEqualTo("LOT-1");
  }

  @Test
  void activeSetReadsOnlyRequestedFundDateAndSourcesAcrossStagingTables() {
    List<String> funds = List.of("CREDIT", "EQUITY_LS", "CREDIT");
    List<LocalDate> dates = List.of(D, D, D.plusDays(1));
    for (int i = 0; i < funds.size(); i++) {
      String fund = funds.get(i);
      LocalDate date = dates.get(i);
      ObjectNode payload = mapper.createObjectNode();
      payload.put("account_id", "A"); payload.put("security_id", "S1"); payload.put("currency", "USD");
      payload.put("lot_id", "L-" + fund + "-" + date); payload.put("open_trade_date", D.toString());
      payload.put("open_seq", 1); payload.put("open_qty", 1); payload.put("unit_cost", 1);
      payload.put("remaining_qty", 1); payload.put("relieved_qty_today", 0); payload.put("status", "OPEN");
      Fixture lot = feed("INT_IBOR", "IBOR_LOT", fund, date, UUID.randomUUID(), null, null, payload);
      ingest.acceptFeed(lot.topic, 0, 401 + i, lot.json);
    }
    var active = activeSetLoader.load("CREDIT", D, List.of("INT_IBOR"));
    assertThat(active.iborLots()).hasSize(1);
    assertThat(active.iborLots().get(0).lotId()).isEqualTo("L-CREDIT-" + D);
  }

  @Test
  void transientFailuresRetryAndFailureAfterStagingRollsBack() throws Exception {
    startListeners();
    jdbc.execute("CREATE SEQUENCE ingest_retry_seq START 1");
    jdbc.execute(
        "CREATE FUNCTION test_ingest_retry() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE n"
            + " bigint; BEGIN n:=nextval('ingest_retry_seq'); IF NEW.account_id='RETRY' AND n<=2"
            + " THEN RAISE EXCEPTION 'transient test' USING ERRCODE='40001'; END IF; IF"
            + " NEW.account_id='ALWAYS' THEN RAISE EXCEPTION 'transient test' USING"
            + " ERRCODE='40001'; END IF; IF NEW.account_id='ROLLBACK' THEN RAISE EXCEPTION"
            + " 'rollback test' USING ERRCODE='40001'; END IF; RETURN NEW; END $$");
    jdbc.execute(
        "CREATE TRIGGER test_ingest_retry AFTER INSERT ON staging_position FOR EACH ROW EXECUTE"
            + " FUNCTION test_ingest_retry()");
    try (KafkaConsumer<String, String> c = dltConsumer()) {
      c.subscribe(List.of("recon.internal.positions.v1.DLT"));
      c.poll(java.time.Duration.ofMillis(500));
      Fixture retry =
          feed(
              "INT_POS",
              "POSITION",
              "CREDIT",
              D,
              UUID.randomUUID(),
              null,
              null,
              positionPayload("RETRY", 4));
      kafka.send(retry.topic, retry.messageId(), retry.json).join();
      awaitSql(
          "select count(*) from staging_position where account_id='RETRY'",
          1,
          java.time.Duration.ofSeconds(30));
      assertThat(jdbc.queryForObject("select last_value from ingest_retry_seq", Long.class))
          .isEqualTo(3L);
      Fixture always =
          feed(
              "INT_POS",
              "POSITION",
              "CREDIT",
              D,
              UUID.randomUUID(),
              null,
              null,
              positionPayload("ALWAYS", 4));
      kafka.send(always.topic, always.messageId(), always.json).join();
      List<String> dlt = pollDlt(c, 1, java.time.Duration.ofSeconds(40));
      assertThat(dlt).anyMatch(x -> x.contains(always.messageId()));
      Fixture rollback =
          feed(
              "INT_POS",
              "POSITION",
              "CREDIT",
              D,
              UUID.randomUUID(),
              null,
              null,
              positionPayload("ROLLBACK", 4));
      assertThatThrownBy(() -> ingest.acceptFeed(rollback.topic, 0, 99, rollback.json))
          .isInstanceOf(RuntimeException.class);
      assertThat(
              jdbc.queryForObject(
                  "select count(*) from ingest_message where message_id=?",
                  Integer.class,
                  rollback.id))
          .isZero();
      assertThat(
              jdbc.queryForObject(
                  "select count(*) from staging_position where message_id=?",
                  Integer.class,
                  rollback.id))
          .isZero();
      jdbc.execute("DROP TRIGGER test_ingest_retry ON staging_position");
      jdbc.execute("DROP FUNCTION test_ingest_retry()");
      ingest.acceptFeed(rollback.topic, 0, 100, rollback.json);
      assertThat(
              jdbc.queryForObject(
                  "select count(*) from staging_position where message_id=?",
                  Integer.class,
                  rollback.id))
          .isEqualTo(1);
    }
  }

  @Test
  void extraRecordsAndEqualCountHashMismatchAreBlocking() {
    Fixture a =
        feed(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            positionPayload("A", 1));
    ingest.acceptManifest(manifest(a, "BASE", 1, List.of(a)));
    ingest.acceptFeed(a.topic, 0, 1, a.json);
    Fixture extra =
        feed("INT_POS", "POSITION", "CREDIT", D, a.batchId, null, null, positionPayload("B", 2));
    ingest.acceptFeed(extra.topic, 0, 2, extra.json);
    assertThat(
            jdbc.queryForObject(
                "select status from batch_manifest where batch_id=?", String.class, a.batchId))
        .isEqualTo("MISMATCH");
    assertIssue("MANIFEST_MISMATCH", "EXTRA_RECORDS");
    Fixture h =
        feed(
            "INT_CASH",
            "CASH_BALANCE",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            balancePayload());
    ingest.acceptManifest(manifestWithHash(h, "BASE", 1, "0".repeat(64)));
    ingest.acceptFeed(h.topic, 0, 3, h.json);
    assertThat(
            jdbc.queryForObject(
                "select status from batch_manifest where batch_id=?", String.class, h.batchId))
        .isEqualTo("MISMATCH");
    assertIssue("MANIFEST_MISMATCH", "HASH_MISMATCH");
  }

  @Test
  void gapClearsAndNewCompleteDigestTriggerAppearsWhenMissingCorrectionArrives() {
    List<Fixture> base = seedR3Base("CREDIT", D);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where kind='COMPLETE'", Integer.class))
        .isEqualTo(1);
    Fixture third =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "ADD",
            null,
            tradePayload());
    ingest.acceptManifest(manifest(third, "CORRECTION", 3, List.of(third)));
    ingest.acceptFeed(third.topic, 0, 20, third.json);
    assertThat(status.sourceStates("CREDIT", D).get("INT_TRD")).isEqualTo("GAP");
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where kind='COMPLETE'", Integer.class))
        .isEqualTo(1);
    Fixture second =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "ADD",
            null,
            tradePayload());
    ingest.acceptManifest(manifest(second, "CORRECTION", 2, List.of(second)));
    ingest.acceptFeed(second.topic, 0, 21, second.json);
    assertThat(status.sourceStates("CREDIT", D).get("INT_TRD")).isEqualTo("COMPLETE");
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where kind='COMPLETE'", Integer.class))
        .isEqualTo(2);
    assertThat(
            jdbc.queryForObject(
                "select count(distinct input_digest) from run_trigger where kind='COMPLETE'",
                Integer.class))
        .isEqualTo(2);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='BATCH_SEQUENCE_GAP' and"
                    + " status='OPEN'",
                Integer.class))
        .isZero();
  }

  @Test
  void duplicateBaseManifestCreatesConflictAndBlockingIssue() {
    Fixture first =
        feed(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            positionPayload("A", 1));
    Fixture second =
        feed(
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            positionPayload("B", 2));
    ingest.acceptManifest(manifest(first, "BASE", 1, List.of(first)));
    ingest.acceptManifest(manifest(second, "BASE", 1, List.of(second)));
    assertThat(jdbc.queryForObject("select count(*) from manifest_conflict", Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='DUPLICATE_BASE_BATCH' and"
                    + " status='OPEN'",
                Integer.class))
        .isEqualTo(1);
  }

  @Test
  void orphanClearsAndForkOrCrossTypeReplacementRaisesCorrectionConflict() {
    UUID original = UUID.randomUUID();
    Fixture orphan =
        feed(
            UUID.randomUUID(),
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "REPLACE",
            original,
            positionPayload("A", 1));
    ingest.acceptFeed(orphan.topic, 0, 1, orphan.json);
    assertIssue("ORPHAN_CORRECTION", null);
    Fixture base =
        feed(
            original,
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            positionPayload("A", 2));
    ingest.acceptFeed(base.topic, 0, 2, base.json);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='ORPHAN_CORRECTION' and"
                    + " status='OPEN'",
                Integer.class))
        .isZero();
    Fixture fork1 =
        feed(
            UUID.randomUUID(),
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "REPLACE",
            original,
            positionPayload("A", 3));
    Fixture fork2 =
        feed(
            UUID.randomUUID(),
            "INT_POS",
            "POSITION",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "REPLACE",
            original,
            positionPayload("A", 4));
    ingest.acceptFeed(fork1.topic, 0, 3, fork1.json);
    ingest.acceptFeed(fork2.topic, 0, 4, fork2.json);
    assertIssue("CORRECTION_CONFLICT", null);
    Fixture cash =
        feed(
            "INT_CASH",
            "CASH_BALANCE",
            "CREDIT",
            D,
            UUID.randomUUID(),
            null,
            null,
            balancePayload());
    ingest.acceptFeed(cash.topic, 0, 5, cash.json);
    Fixture wrongType =
        feed(
            UUID.randomUUID(),
            "INT_CASH",
            "CASH_MOVEMENT",
            "CREDIT",
            D,
            UUID.randomUUID(),
            "REPLACE",
            cash.id,
            movementPayload());
    ingest.acceptFeed(wrongType.topic, 0, 6, wrongType.json);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='CORRECTION_CONFLICT' and"
                    + " status='OPEN'",
                Integer.class))
        .isEqualTo(2);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='CORRECTION_CONFLICT' and"
                    + " status='OPEN' and source_id='INT_POS'",
                Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='CORRECTION_CONFLICT' and"
                    + " status='OPEN' and source_id='INT_CASH'",
                Integer.class))
        .isEqualTo(1);
  }

  @Test
  void cutoffCreatesIncompleteTriggerAndCompletenessClearsWhenSourceCompletes() {
    clock.set(Instant.parse("2027-01-04T23:00:00Z"));
    ingest.evaluateCutoffs(0);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from run_trigger where fund_id='CREDIT' and recon_type='R1' and"
                    + " kind='CUTOFF_INCOMPLETE'",
                Integer.class))
        .isEqualTo(1);
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='COMPLETENESS' and source_id='CUST_A'"
                    + " and fund_id='CREDIT' and status='OPEN'",
                Integer.class))
        .isGreaterThan(0);
    Fixture cust =
        feed(
            "CUST_A",
            "HOLDING",
            "CREDIT",
            LocalDate.parse("2027-01-04"),
            UUID.randomUUID(),
            null,
            null,
            positionPayload("A", 1));
    ingest.acceptManifest(manifest(cust, "BASE", 1, List.of(cust)));
    ingest.acceptFeed(cust.topic, 0, 1, cust.json);
    assertThat(status.sourceStates("CREDIT", cust.date).get("CUST_A")).isEqualTo("COMPLETE");
    assertThat(
            jdbc.queryForObject(
                "select count(*) from ingest_issue where code='COMPLETENESS' and fund_id='CREDIT'"
                    + " and source_id='CUST_A' and status='OPEN'",
                Integer.class))
        .isZero();
  }

  @Test
  void concurrentFinalSourceRecordsCreateExactlyOneTriggerPerInput() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      int made = 0;
      for (LocalDate d = LocalDate.parse("2027-02-01"); made < 20; d = d.plusDays(1)) {
        if (d.getDayOfWeek().getValue() > 5) continue;
        Fixture a =
            feed(
                "INT_TRD",
                "TRADE_ALLOCATION",
                "EQUITY_LS",
                d,
                UUID.randomUUID(),
                null,
                null,
                tradePayload());
        Fixture b =
            feed(
                "PB_A",
                "TRADE_CONFIRM",
                "EQUITY_LS",
                d,
                UUID.randomUUID(),
                null,
                null,
                tradePayload());
        ingest.acceptManifest(manifest(a, "BASE", 1, List.of(a)));
        ingest.acceptManifest(manifest(b, "BASE", 1, List.of(b)));
        Future<?> x = pool.submit(() -> ingest.acceptFeed(a.topic, 0, 1, a.json));
        Future<?> y = pool.submit(() -> ingest.acceptFeed(b.topic, 1, 1, b.json));
        x.get();
        y.get();
        made++;
      }
      assertThat(
              jdbc.queryForObject(
                  "select count(*) from run_trigger where fund_id='EQUITY_LS' and recon_type='R3'"
                      + " and kind='COMPLETE'",
                  Integer.class))
          .isEqualTo(20);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void lockedCloseMarksLaterFeedAsLate() {
    LocalDate date = LocalDate.parse("2027-01-04");
    String run = "a".repeat(64);
    UUID close = UUID.randomUUID();
    jdbc.update(
        "insert into"
            + " recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
            + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,"
            + "matcher_build_id,input_digest,git_commit)"
            + " values (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        run,
        "EQUITY_LS",
        "R3",
        date,
        "COMPLETE",
        "b".repeat(64),
        "c".repeat(64),
        "d".repeat(64),
        "e".repeat(64),
        "f".repeat(64),
        "1".repeat(64),
        "0".repeat(64),
        "none");
    jdbc.update(
        "insert into close(id,fund_id,recon_type,as_of_date) values (?,?,?,?)",
        close,
        "EQUITY_LS",
        "R3",
        date);
    jdbc.update(
        "insert into close_version(id,close_id,version_no,run_id,status) values (?,?,?,?,?)",
        UUID.randomUUID(),
        close,
        1,
        run,
        "LOCKED");
    Fixture f =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            "EQUITY_LS",
            date,
            UUID.randomUUID(),
            null,
            null,
            tradePayload());
    ingest.acceptFeed(f.topic, 0, 1, f.json);
    assertThat(
            jdbc.queryForObject(
                "select late from ingest_message where message_id=?", Boolean.class, f.id))
        .isTrue();
  }

  @Test
  void pendingInputReasonsShowIncompleteSourceAndBlockingIssueThenClearOnCleanInput() {
    Fixture bad =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            "EQUITY_LS",
            D,
            UUID.randomUUID(),
            null,
            null,
            tradePayload());
    ingest.acceptFeed(bad.topic, 0, 1, bad.json);
    Fixture changed =
        feed(
            bad.id,
            "INT_TRD",
            "TRADE_ALLOCATION",
            "EQUITY_LS",
            D,
            bad.batchId,
            null,
            null,
            tradePayload());
    changed.payload.put("quantity", 999);
    String changedJson = write(changed.root);
    ingest.acceptFeed(changed.topic, 0, 2, changedJson);
    List<String> reasons = status.pendingInputReasons("EQUITY_LS", "R3", D);
    assertThat(reasons).anyMatch(x -> x.contains("PB_A"));
    assertThat(reasons).anyMatch(x -> x.startsWith("MESSAGE_ID_CONFLICT"));
    LocalDate cleanDate = LocalDate.parse("2027-01-05");
    seedR3Base("EQUITY_LS", cleanDate);
    assertThat(status.pendingInputReasons("EQUITY_LS", "R3", cleanDate)).isEmpty();
  }

  private void assertIssue(String code, String reason) {
    Integer count =
        reason == null
            ? jdbc.queryForObject(
                "select count(*) from ingest_issue where code=? and status='OPEN'",
                Integer.class,
                code)
            : jdbc.queryForObject(
                "select count(*) from ingest_issue where code=? and status='OPEN' and"
                    + " details->>'reason'=?",
                Integer.class,
                code,
                reason);
    assertThat(count).isGreaterThan(0);
  }

  private List<Fixture> seedR3Base(String fund, LocalDate date) {
    Fixture a =
        feed(
            "INT_TRD",
            "TRADE_ALLOCATION",
            fund,
            date,
            UUID.randomUUID(),
            null,
            null,
            tradePayload());
    Fixture b =
        feed(
            fund.equals("CREDIT") ? "PB_B" : "PB_A",
            "TRADE_CONFIRM",
            fund,
            date,
            UUID.randomUUID(),
            null,
            null,
            tradePayload());
    ingest.acceptManifest(manifest(a, "BASE", 1, List.of(a)));
    ingest.acceptManifest(manifest(b, "BASE", 1, List.of(b)));
    ingest.acceptFeed(a.topic, 0, 1, a.json);
    ingest.acceptFeed(b.topic, 0, 1, b.json);
    return List.of(a, b);
  }

  private Fixture feed(
      String source,
      String type,
      String fund,
      LocalDate date,
      UUID batch,
      String action,
      UUID corrects,
      ObjectNode payload) {
    return feed(UUID.randomUUID(), source, type, fund, date, batch, action, corrects, payload);
  }

  private Fixture feed(
      UUID id,
      String source,
      String type,
      String fund,
      LocalDate date,
      UUID batch,
      String action,
      UUID corrects,
      ObjectNode payload) {
    ObjectNode root = mapper.createObjectNode();
    root.put("schema_version", 1);
    root.put("message_id", id.toString());
    root.put("source_id", source);
    root.put("record_type", type);
    root.put("fund_id", fund);
    root.put("as_of_date", date.toString());
    root.put("batch_id", batch.toString());
    if (action == null) root.putNull("action");
    else root.put("action", action);
    if (corrects == null) root.putNull("corrects");
    else root.put("corrects", corrects.toString());
    root.put("produced_at", Instant.parse("2027-01-04T21:10:00Z").toString());
    root.set("payload", payload);
    String topic =
        switch (source) {
          case "INT_POS" -> "recon.internal.positions.v1";
          case "INT_TRD" -> "recon.internal.trades.v1";
          case "INT_CASH" -> "recon.internal.cash.v1";
          case "INT_IBOR" -> "recon.internal.ibor.v1";
          case "ABOR" -> "recon.abor.v1";
          case "CUST_A", "CUST_B" -> "recon.custodian.statements.v1";
          default -> "recon.pb.statements.v1";
        };
    return new Fixture(id, batch, source, type, fund, date, topic, payload, root, write(root));
  }

  private String manifest(Fixture f, String kind, int seq, List<Fixture> records) {
    return manifestWithHash(
        f,
        kind,
        seq,
        ContentHash.batch(
            records.stream()
                .map(
                    r ->
                        new ContentHash.MessageDigestRow(
                            r.id.toString(),
                            ContentHash.sha256(CanonicalJson.canonicalize(r.payload))))
                .toList()));
  }

  private String manifestWithHash(Fixture f, String kind, int seq, String hash) {
    ObjectNode m = mapper.createObjectNode();
    m.put("schema_version", 1);
    m.put("batch_id", f.batchId.toString());
    m.put("source_id", f.source);
    m.put("fund_id", f.fund);
    m.put("as_of_date", f.date.toString());
    m.put("batch_seq", seq);
    m.put("batch_kind", kind);
    m.put("record_count", 1);
    m.put("content_hash", hash);
    m.put("produced_at", "2027-01-04T21:10:00Z");
    return write(m);
  }

  private ObjectNode positionPayload(String account, double quantity) {
    ObjectNode p = mapper.createObjectNode();
    p.put("account_id", account);
    p.put("security_id", "US0378331005");
    p.put("currency", "USD");
    p.put("quantity", quantity);
    p.put("price", 10);
    return p;
  }

  private ObjectNode tradePayload() {
    ObjectNode p = mapper.createObjectNode();
    p.put("account_id", "ACC1");
    p.put("security_id", "US0378331005");
    p.put("currency", "USD");
    p.put("trade_id", "T1");
    p.put("block_id", "B1");
    p.put("side", "BUY");
    p.put("trade_date", "2027-01-04");
    p.put("settlement_date", "2027-01-06");
    p.put("quantity", 10);
    p.put("price", 12.5);
    p.put("settlement_cash", 125);
    return p;
  }

  private ObjectNode balancePayload() {
    ObjectNode p = mapper.createObjectNode();
    p.put("account_id", "ACC1");
    p.put("currency", "USD");
    p.put("opening_balance", 10);
    p.put("closing_balance", 12);
    return p;
  }

  private ObjectNode movementPayload() {
    ObjectNode p = mapper.createObjectNode();
    p.put("account_id", "ACC1");
    p.put("currency", "USD");
    p.put("movement_id", "M1");
    p.put("value_date", "2027-01-04");
    p.put("signed_amount", 2);
    p.put("movement_type", "FEE");
    p.put("reference", "FEE1");
    return p;
  }

  private String write(Object x) {
    try {
      return mapper.writeValueAsString(x);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private KafkaConsumer<String, String> dltConsumer() {
    Properties p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    return new KafkaConsumer<>(p);
  }

  private List<String> pollDlt(
      KafkaConsumer<String, String> c, int expected, java.time.Duration timeout) {
    long until = System.nanoTime() + timeout.toNanos();
    List<String> found = new ArrayList<>();
    while (System.nanoTime() < until && found.size() < expected) {
      var records = c.poll(java.time.Duration.ofMillis(250));
      records.forEach(
          r -> {
            found.add(r.value());
            assertThat(r.headers().lastHeader("kafka_dlt-exception-fqcn")).isNotNull();
          });
    }
    return found;
  }

  private void awaitSql(String sql, int expected, java.time.Duration timeout)
      throws InterruptedException {
    long until = System.nanoTime() + timeout.toNanos();
    while (System.nanoTime() < until) {
      if (jdbc.queryForObject(sql, Integer.class) == expected) return;
      Thread.sleep(100);
    }
    assertThat(jdbc.queryForObject(sql, Integer.class)).isEqualTo(expected);
  }

  private record Fixture(
      UUID id,
      UUID batchId,
      String source,
      String type,
      String fund,
      LocalDate date,
      String topic,
      ObjectNode payload,
      ObjectNode root,
      String json) {
    String messageId() {
      return id.toString();
    }
  }
}
