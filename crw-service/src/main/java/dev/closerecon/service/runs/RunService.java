package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.dq.DqChecks;
import dev.closerecon.core.dq.DqResult;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import dev.closerecon.service.ingest.IngestConfiguration.FundSources;
import dev.closerecon.service.ingest.IngestStatusQuery;
import dev.closerecon.service.FundLock;
import dev.closerecon.service.reference.MatcherBuildInfo;
import dev.closerecon.service.reference.ReferenceSnapshots;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class RunService {
  private final JdbcClient jdbc;
  private final ExpectedSources expected;
  private final IngestStatusQuery ingest;
  private final ActiveSetLoader activeSets;
  private final ReferenceSnapshots snapshots;
  private final MatcherBuildInfo buildInfo;
  private final BusinessCalendar calendar;
  private final ObjectMapper json;
  private final MeterRegistry meters;
  private final Clock clock;
  private final TransactionTemplate transactions;
  private final RunMatchingService matching;
  private final BreakEpisodeService episodes;
  private final CloseLifecycleService closes;
  private final LifecyclePersistence lifecyclePersistence;
  private final FundLock fundLock;

  public RunService(
      JdbcClient jdbc,
      ExpectedSources expected,
      IngestStatusQuery ingest,
      ActiveSetLoader activeSets,
      ReferenceSnapshots snapshots,
      MatcherBuildInfo buildInfo,
      BusinessCalendar calendar,
      ObjectMapper json,
      MeterRegistry meters,
      Clock clock,
      org.springframework.transaction.PlatformTransactionManager transactionManager,
      RunMatchingService matching,
      BreakEpisodeService episodes,
      CloseLifecycleService closes,
      LifecyclePersistence lifecyclePersistence,
      FundLock fundLock) {
    this.jdbc = jdbc;
    this.expected = expected;
    this.ingest = ingest;
    this.activeSets = activeSets;
    this.snapshots = snapshots;
    this.buildInfo = buildInfo;
    this.calendar = calendar;
    this.json = json;
    this.meters = meters;
    this.clock = clock;
    this.transactions = new TransactionTemplate(transactionManager);
    this.matching = matching;
    this.episodes = episodes;
    this.closes = closes;
    this.lifecyclePersistence = lifecyclePersistence;
    this.fundLock = fundLock;
  }

  @Scheduled(fixedDelayString = "${crw.runs.consume-delay-ms:1000}")
  public int consumePending() {
    int created = 0;
    while (true) {
      Boolean didCreate = transactions.execute(status -> consumeOne());
      if (didCreate == null) return created;
      if (didCreate) created++;
    }
  }

  private Boolean consumeOne() {
    TriggerCandidate candidate =
        jdbc.sql(
                "SELECT id,fund_id FROM run_trigger WHERE consumed_at IS NULL"
                    + " ORDER BY created_at,id LIMIT 1")
            .query(
                (rs, n) -> new TriggerCandidate(rs.getObject(1, UUID.class), rs.getString(2)))
            .optional()
            .orElse(null);
    if (candidate == null) return null;
    fundLock.acquire(candidate.fund);
    Trigger trigger =
        jdbc.sql(
                "SELECT id,fund_id,recon_type,as_of_date FROM run_trigger WHERE id=:id AND"
                    + " consumed_at IS NULL FOR UPDATE")
            .param("id", candidate.id)
            .query(
                (rs, n) ->
                    new Trigger(
                        rs.getObject(1, UUID.class),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getDate(4).toLocalDate()))
            .optional()
            .orElse(null);
    if (trigger == null) return false;
    RunResult result =
        createRun(trigger.fund, trigger.type, trigger.date, trigger.id, false, false);
    jdbc.sql("UPDATE run_trigger SET consumed_at=:now WHERE id=:id AND consumed_at IS NULL")
        .param("now", timestamp(clock.instant()))
        .param("id", trigger.id)
        .update();
    return result.created();
  }

  @Transactional
  public RunResult createDirect(String fund, String reconType, LocalDate date) {
    fundLock.acquire(fund);
    List<String> required = requiredSources(fund, reconType);
    Map<String, String> states = ingest.sourceStates(fund, date);
    boolean complete = required.stream().allMatch(source -> "COMPLETE".equals(states.get(source)));
    if (!complete && !cutoffPassed(fund, date))
      throw new PendingInputException(pendingReasons(fund, reconType, date));
    UUID triggerId =
        jdbc.sql(
                "SELECT id FROM run_trigger WHERE fund_id=:fund AND recon_type=:type AND"
                    + " as_of_date=:date AND consumed_at IS NULL ORDER BY created_at,id LIMIT 1")
            .param("fund", fund)
            .param("type", reconType)
            .param("date", date)
            .query(UUID.class)
            .optional()
            .orElse(null);
    RunResult result = createRun(fund, reconType, date, triggerId, true, false);
    if (triggerId != null)
      jdbc.sql("UPDATE run_trigger SET consumed_at=:now WHERE id=:id AND consumed_at IS NULL")
          .param("now", timestamp(clock.instant()))
          .param("id", triggerId)
          .update();
    return result;
  }

  @Transactional
  public RunResult createReopenRun(String fund, String reconType, LocalDate date) {
    // Called from CloseTransitionService after it has acquired the fund lock and locked the close.
    fundLock.acquire(fund);
    List<String> required = requiredSources(fund, reconType);
    Map<String, String> states = ingest.sourceStates(fund, date);
    boolean complete = required.stream().allMatch(source -> "COMPLETE".equals(states.get(source)));
    if (!complete) throw new PendingInputException(pendingReasons(fund, reconType, date));
    UUID triggerId =
        jdbc.sql(
                "SELECT id FROM run_trigger WHERE fund_id=:fund AND recon_type=:type "
                    + "AND as_of_date=:date AND consumed_at IS NULL ORDER BY created_at,id LIMIT 1")
            .param("fund", fund)
            .param("type", reconType)
            .param("date", date)
            .query(UUID.class)
            .optional()
            .orElse(null);
    RunResult result = createRun(fund, reconType, date, triggerId, true, true);
    if (triggerId != null) {
      jdbc.sql("UPDATE run_trigger SET consumed_at=:now WHERE id=:id AND consumed_at IS NULL")
          .param("now", timestamp(clock.instant()))
          .param("id", triggerId)
          .update();
    }
    return result;
  }

  private RunResult createRun(
      String fund,
      String reconType,
      LocalDate date,
      UUID triggerId,
      boolean validate,
      boolean allowLocked) {
    List<String> required = requiredSources(fund, reconType);
    Map<String, String> states = ingest.sourceStates(fund, date);
    boolean complete = required.stream().allMatch(source -> "COMPLETE".equals(states.get(source)));
    boolean cutoff = cutoffPassed(fund, date);
    if (validate && !complete && !cutoff)
      throw new PendingInputException(pendingReasons(fund, reconType, date));
    if (!complete && !cutoff) return new RunResult(null, false, null);
    if (!allowLocked && closes.isLocked(fund, reconType, date)) {
      if (validate)
        throw new IllegalStateException(
            "Close is locked; late data must be handled as an exception");
      return new RunResult(null, false, null);
    }

    Map<String, String> referenceIds = snapshots.current();
    List<MessageDigestRow> messageRows = messageRows(fund, date, required);
    List<String> messageLines =
        messageRows.stream()
            .map(row -> "msg:" + row.messageId() + ":" + row.payloadSha256() + "\n")
            .toList();
    String inputDigest =
        ContentHash.batch(
            messageRows.stream()
                .map(row -> new ContentHash.MessageDigestRow(row.messageId(), row.payloadSha256()))
                .toList());
    List<String> lines = new ArrayList<>(messageLines);
    lines.addAll(manifestLines(fund, date, required));
    lines.add("xref:" + referenceIds.get("SECURITY_XREF") + "\n");
    lines.add("fx:" + referenceIds.get("FX") + "\n");
    lines.add("calendar:" + referenceIds.get("CALENDAR") + "\n");
    lines.add("expected_sources:" + referenceIds.get("EXPECTED_SOURCES") + "\n");
    lines.add("match_rules:" + referenceIds.get("MATCH_RULES") + "\n");
    if ("R4".equals(reconType) || "R5".equals(reconType)) {
      lines.add("security_terms:" + referenceIds.get("SECURITY_TERMS") + "\n");
      lines.add("ownership:" + referenceIds.get("OWNERSHIP") + "\n");
    }
    lines.add("matcher:" + buildInfo.matcherBuildId() + "\n");
    String runId = ContentHash.sha256(String.join("", lines));
    String status = complete ? "COMPLETE" : "BLOCKED_INCOMPLETE";
    Integer exists =
        jdbc.sql("SELECT count(*) FROM recon_run WHERE id=:id")
            .param("id", runId)
            .query(Integer.class)
            .single();
    if (exists != 0) return new RunResult(runId, false, status);

    long started = System.nanoTime();
    int inserted =
        jdbc.sql(
                "INSERT INTO"
                    + " recon_run(id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
                    + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,"
                    + "security_terms_snapshot_id,ownership_snapshot_id,"
                    + "matcher_build_id,input_digest,trigger_id,git_commit)"
                    + " VALUES"
                    + " (:id,:fund,:type,:date,:status,:xref,:fx,:calendar,:expected,:rules,:terms,:ownership,:matcher,:digest,:trigger,:git)"
                    + " ON CONFLICT(id) DO NOTHING")
            .param("id", runId)
            .param("fund", fund)
            .param("type", reconType)
            .param("date", date)
            .param("status", status)
            .param("xref", referenceIds.get("SECURITY_XREF"))
            .param("fx", referenceIds.get("FX"))
            .param("calendar", referenceIds.get("CALENDAR"))
            .param("expected", referenceIds.get("EXPECTED_SOURCES"))
            .param("rules", referenceIds.get("MATCH_RULES"))
            .param("terms", ("R4".equals(reconType) || "R5".equals(reconType)) ? referenceIds.get("SECURITY_TERMS") : null)
            .param("ownership", ("R4".equals(reconType) || "R5".equals(reconType)) ? referenceIds.get("OWNERSHIP") : null)
            .param("matcher", buildInfo.matcherBuildId())
            .param("digest", inputDigest)
            .param("trigger", triggerId)
            .param("git", buildInfo.gitCommit())
            .update();
    if (inserted == 0) return new RunResult(runId, false, status);

    meters.counter("crw.runs.created", "status", status).increment();
    copyIngestIssues(runId, fund, reconType, date, required);
    ActiveSet current = activeSets.load(fund, date, required);
    LocalDate previousDate = calendar.previousBusinessDay(date);
    ActiveSet previous = activeSets.load(fund, previousDate, required);
    for (DqResult result :
        DqChecks.evaluate(reconType, date, current.dqRecords(), previous.dqRecords(), calendar)) {
      insertDq(
          runId,
          fund,
          reconType,
          date,
          "RUN",
          result.code(),
          result.severity().name(),
          result.count(),
          result.sampleIds(),
          result.details());
      meters
          .counter("crw.dq.results", "code", result.code(), "severity", result.severity().name())
          .increment();
    }
    matching.matchAndPersist(runId, fund, reconType, date, required);
    episodes.recompute(fund, reconType);
    if (complete) closes.onRun(fund, reconType, date, runId);
    lifecyclePersistence.writeRunCreated(runId, fund, reconType, date, status);
    meters
        .timer("crw.runs.create")
        .record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
    return new RunResult(runId, true, status);
  }

  private void copyIngestIssues(
      String runId, String fund, String type, LocalDate date, List<String> required) {
    List<Issue> issues =
        jdbc.sql(
                "SELECT code,severity,message_ids::text,details::text FROM ingest_issue WHERE"
                    + " fund_id=:fund AND as_of_date=:date AND status='OPEN' AND source_id IN"
                    + " (:sources) ORDER BY code,scope_key")
            .param("fund", fund)
            .param("date", date)
            .param("sources", required)
            .query(
                (rs, n) ->
                    new Issue(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)))
            .list();
    for (Issue issue : issues) {
      List<String> ids = jsonArray(issue.messageIds);
      insertDq(
          runId,
          fund,
          type,
          date,
          "INGEST",
          issue.code,
          "BLOCKING",
          Math.max(1, ids.size()),
          ids,
          jsonObject(issue.details));
      meters.counter("crw.dq.results", "code", issue.code, "severity", "BLOCKING").increment();
    }
  }

  private void insertDq(
      String runId,
      String fund,
      String type,
      LocalDate date,
      String origin,
      String code,
      String severity,
      long count,
      List<String> sampleIds,
      Map<String, Object> details) {
    jdbc.sql(
            "INSERT INTO"
                + " dq_result(id,run_id,fund_id,as_of_date,recon_type,origin,code,severity,item_count,sample_ids,details)"
                + " VALUES (:id,:run,:fund,:date,:type,:origin,:code,:severity,:count,CAST(:samples"
                + " AS jsonb),CAST(:details AS jsonb))")
        .param("id", UUID.randomUUID())
        .param("run", runId)
        .param("fund", fund)
        .param("date", date)
        .param("type", type)
        .param("origin", origin)
        .param("code", code)
        .param("severity", severity)
        .param("count", count)
        .param("samples", writeJson(sampleIds))
        .param("details", writeJson(details))
        .update();
  }

  private List<MessageDigestRow> messageRows(String fund, LocalDate date, List<String> sources) {
    return jdbc.sql(
            "SELECT message_id::text,payload_sha256 FROM ingest_message WHERE fund_id=:fund AND"
                + " as_of_date=:date AND source_id IN (:sources) ORDER BY"
                + " message_id,payload_sha256")
        .param("fund", fund)
        .param("date", date)
        .param("sources", sources)
        .query((rs, n) -> new MessageDigestRow(rs.getString(1), rs.getString(2)))
        .list();
  }

  private List<String> manifestLines(String fund, LocalDate date, List<String> sources) {
    return jdbc.sql(
            "SELECT 'manifest:'||batch_id::text||':'||record_count||':'||content_hash||E'\\n"
                + "' FROM batch_manifest WHERE fund_id=:fund AND as_of_date=:date AND source_id IN"
                + " (:sources) ORDER BY batch_id")
        .param("fund", fund)
        .param("date", date)
        .param("sources", sources)
        .query(String.class)
        .list();
  }

  private List<String> requiredSources(String fund, String type) {
    FundSources config = expected.fund(fund);
    if (config == null) throw new IllegalArgumentException("Unknown fund: " + fund);
    List<String> sources = config.reconTypes().get(type);
    if (sources == null) throw new IllegalArgumentException("Unknown reconciliation type: " + type);
    return sources;
  }

  private List<String> pendingReasons(String fund, String type, LocalDate date) {
    return ingest.pendingInputReasons(fund, type, date);
  }

  private boolean cutoffPassed(String fund, LocalDate date) {
    FundSources config = expected.fund(fund);
    Instant cutoff = date.atTime(config.cutoff()).toInstant(ZoneOffset.UTC);
    return !clock.instant().isBefore(cutoff);
  }

  private List<String> jsonArray(String raw) {
    try {
      List<String> result = new ArrayList<>();
      json.readTree(raw).forEach(value -> result.add(value.asText()));
      return result;
    } catch (Exception e) {
      throw new IllegalStateException("Invalid issue message_ids JSON", e);
    }
  }

  private Map<String, Object> jsonObject(String raw) {
    try {
      Map<String, Object> result = new LinkedHashMap<>();
      json.readTree(raw)
          .fields()
          .forEachRemaining(
              entry ->
                  result.put(entry.getKey(), json.convertValue(entry.getValue(), Object.class)));
      return result;
    } catch (Exception e) {
      throw new IllegalStateException("Invalid issue details JSON", e);
    }
  }

  private String writeJson(Object value) {
    try {
      return json.writeValueAsString(value);
    } catch (Exception e) {
      throw new IllegalStateException("Could not encode JSON", e);
    }
  }

  private static OffsetDateTime timestamp(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  private record MessageDigestRow(String messageId, String payloadSha256) {}

  public record RunResult(String id, boolean created, String status) {}

  private record Trigger(UUID id, String fund, String type, LocalDate date) {}

  private record TriggerCandidate(UUID id, String fund) {}

  private record Issue(String code, String severity, String messageIds, String details) {}
}
