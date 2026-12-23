package dev.closerecon.service.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.model.EnvelopeRules;
import dev.closerecon.service.ingest.FeedValidator.ValidatedFeed;
import dev.closerecon.service.ingest.FeedValidator.ValidatedManifest;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import dev.closerecon.service.ingest.IngestConfiguration.FundSources;
import dev.closerecon.service.FundLock;
import dev.closerecon.service.signoff.PostCloseExceptionService;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class IngestStateService {
  private final JdbcClient jdbc;
  private final FeedValidator validator;
  private final ExpectedSources expected;
  private final BusinessCalendar calendar;
  private final ObjectMapper json;
  private final MeterRegistry meters;
  private final Clock clock;
  private final TransactionTemplate transactions;
  private final PostCloseExceptionService postCloseExceptions;
  private final FundLock fundLock;

  public IngestStateService(
      JdbcClient jdbc,
      FeedValidator validator,
      ExpectedSources expected,
      BusinessCalendar calendar,
      ObjectMapper json,
      MeterRegistry meters,
      Clock clock,
      org.springframework.transaction.PlatformTransactionManager transactionManager,
      PostCloseExceptionService postCloseExceptions,
      FundLock fundLock) {
    this.jdbc = jdbc;
    this.validator = validator;
    this.expected = expected;
    this.calendar = calendar;
    this.json = json;
    this.meters = meters;
    this.clock = clock;
    this.transactions = new TransactionTemplate(transactionManager);
    this.postCloseExceptions = postCloseExceptions;
    this.fundLock = fundLock;
  }

  @Transactional
  public void acceptFeed(String topic, int partition, long offset, String raw) {
    ValidatedFeed f = validator.parse(topic, raw);
    var m = f.message();
    fundLock.acquire(m.fund_id());
    String identity =
        identityHash(
            m.record_type(),
            m.fund_id(),
            m.as_of_date(),
            m.batch_id().toString(),
            m.action(),
            m.corrects() == null ? null : m.corrects().toString());
    Existing existing =
        jdbc.sql(
                "SELECT"
                    + " record_type,fund_id,as_of_date,batch_id::text,action,corrects::text,payload_sha256"
                    + " FROM ingest_message WHERE source_id=:s AND message_id=:id")
            .param("s", m.source_id())
            .param("id", m.message_id())
            .query(
                (rs, n) ->
                    new Existing(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getDate(3).toLocalDate(),
                        rs.getString(4),
                        rs.getString(5),
                        rs.getString(6),
                        rs.getString(7)))
            .optional()
            .orElse(null);
    if (existing != null) {
      boolean same =
          existing.type.equals(m.record_type())
              && existing.fund.equals(m.fund_id())
              && existing.date.equals(f.asOf())
              && existing.batch.equals(m.batch_id().toString())
              && Objects.equals(existing.action, m.action())
              && Objects.equals(
                  existing.corrects, m.corrects() == null ? null : m.corrects().toString());
      if (same && existing.sha.equals(f.payloadSha())) {
        metric(m.source_id(), "duplicate");
        return;
      }
      jdbc.sql(
              "INSERT INTO"
                  + " message_conflict(source_id,message_id,original_sha256,conflicting_sha256,payload,identity_hash)"
                  + " VALUES (:s,:id,:old,:new,CAST(:raw AS jsonb),:ih) ON CONFLICT"
                  + " (source_id,message_id,conflicting_sha256,identity_hash) DO NOTHING")
          .param("s", m.source_id())
          .param("id", m.message_id())
          .param("old", existing.sha)
          .param("new", f.payloadSha())
          .param("raw", f.canonicalMessage())
          .param("ih", identity)
          .update();
      raiseIssue(
          "MESSAGE_ID_CONFLICT",
          m.source_id(),
          m.fund_id(),
          f.asOf(),
          null,
          m.batch_id(),
          m.source_id() + "|" + m.message_id(),
          List.of(m.message_id().toString()),
          Map.of("messageId", m.message_id().toString()));
      metric(m.source_id(), "conflict");
      return;
    }
    boolean late = isLate(m.fund_id(), f.asOf(), m.source_id());
    jdbc.sql(
            "INSERT INTO"
                + " ingest_message(source_id,message_id,record_type,fund_id,as_of_date,batch_id,action,corrects,payload_sha256,late,topic,partition_no,message_offset,received_at)"
                + " VALUES (:s,:id,:rt,:f,:d,:b,:a,:c,:sha,:late,:t,:p,:o,:now)")
        .param("s", m.source_id())
        .param("id", m.message_id())
        .param("rt", m.record_type())
        .param("f", m.fund_id())
        .param("d", f.asOf())
        .param("b", m.batch_id())
        .param("a", m.action())
        .param("c", m.corrects())
        .param("sha", f.payloadSha())
        .param("late", late)
        .param("t", topic)
        .param("p", partition)
        .param("o", offset)
        .param("now", ts(Instant.now(clock)))
        .update();
    insertStaging(f, partition, offset, late);
    if (m.action() != null)
      jdbc.sql(
              "INSERT INTO message_correction(message_id,source_id,corrects,action) VALUES"
                  + " (:id,:s,:c,:a) ON CONFLICT(message_id) DO NOTHING")
          .param("id", m.message_id())
          .param("s", m.source_id())
          .param("c", m.corrects())
          .param("a", m.action())
          .update();
    evaluateCorrections(m.source_id(), m.fund_id(), f.asOf());
    String batchStatus = evaluateBatch(m.source_id(), m.fund_id(), f.asOf(), m.batch_id());
    boolean declared =
        jdbc.sql("SELECT EXISTS(SELECT 1 FROM batch_manifest WHERE batch_id=:id)")
            .param("id", m.batch_id())
            .query(Boolean.class)
            .single();
    if (late) {
      postCloseExceptions.recordLate(
          m.fund_id(),
          m.source_id(),
          f.asOf(),
          m.batch_id(),
          m.message_id(),
          "MISMATCH".equals(batchStatus));
    }
    String sourceState = evaluateSource(m.source_id(), m.fund_id(), f.asOf());
    if ("COMPLETE".equals(sourceState)) clearCompleteness(m.fund_id(), f.asOf(), m.source_id());
    evaluateTriggers(m.fund_id(), f.asOf(), m.source_id(), Map.of(m.source_id(), sourceState));
    metric(m.source_id(), "stored");
  }

  @Transactional
  public void acceptManifest(String raw) {
    ValidatedManifest v = validator.parseManifest(raw);
    var m = v.message();
    fundLock.acquire(m.fund_id());
    ManifestRow byId =
        jdbc.sql(
                "SELECT"
                    + " source_id,fund_id,as_of_date,batch_seq,batch_kind,record_count,content_hash,schema_version,produced_at"
                    + " FROM batch_manifest WHERE batch_id=:id")
            .param("id", m.batch_id())
            .query(
                (rs, n) ->
                    new ManifestRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getDate(3).toLocalDate(),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getLong(6),
                        rs.getString(7),
                        rs.getInt(8),
                        rs.getTimestamp(9).toInstant()))
            .optional()
            .orElse(null);
    if (byId != null) {
      if (manifestMatches(byId, m, v.asOf())) {
        evaluateBatch(m.source_id(), m.fund_id(), v.asOf(), m.batch_id());
        metricBatch("RECEIVED");
        return;
      }
      recordManifestConflict(m, v, "FIELD_MISMATCH");
      raiseIssue(
          "MANIFEST_MISMATCH",
          m.source_id(),
          m.fund_id(),
          v.asOf(),
          null,
          m.batch_id(),
          "batch|" + m.batch_id(),
          List.of(),
          Map.of("reason", "FIELD_MISMATCH"));
      metricBatch("MISMATCH");
      return;
    }
    ManifestRow sameSeq =
        jdbc.sql(
                "SELECT"
                    + " source_id,fund_id,as_of_date,batch_seq,batch_kind,record_count,content_hash,schema_version,produced_at,batch_id::text"
                    + " FROM batch_manifest WHERE source_id=:s AND fund_id=:f AND as_of_date=:d AND"
                    + " batch_seq=:seq")
            .param("s", m.source_id())
            .param("f", m.fund_id())
            .param("d", v.asOf())
            .param("seq", m.batch_seq())
            .query(
                (rs, n) ->
                    new ManifestRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getDate(3).toLocalDate(),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getLong(6),
                        rs.getString(7),
                        rs.getInt(8),
                        rs.getTimestamp(9).toInstant(),
                        rs.getString(10)))
            .optional()
            .orElse(null);
    if (sameSeq != null) {
      recordManifestConflict(m, v, "DUPLICATE_SEQ");
      if (m.batch_seq() == 1)
        raiseIssue(
            "DUPLICATE_BASE_BATCH",
            m.source_id(),
            m.fund_id(),
            v.asOf(),
            null,
            m.batch_id(),
            m.source_id() + "|" + m.fund_id() + "|" + v.asOf(),
            List.of(sameSeq.batchId),
            Map.of("reason", "DUPLICATE_BASE_BATCH"));
      else
        raiseIssue(
            "MANIFEST_MISMATCH",
            m.source_id(),
            m.fund_id(),
            v.asOf(),
            null,
            m.batch_id(),
            "batch|" + m.batch_id(),
            List.of(),
            Map.of("reason", "DUPLICATE_SEQ"));
      metricBatch("MISMATCH");
      return;
    }
    jdbc.sql(
            "INSERT INTO"
                + " batch_manifest(batch_id,source_id,fund_id,as_of_date,batch_seq,batch_kind,record_count,content_hash,schema_version,produced_at,status)"
                + " VALUES (:id,:s,:f,:d,:seq,:kind,:cnt,:hash,:schema,:prod,'RECEIVED')")
        .param("id", m.batch_id())
        .param("s", m.source_id())
        .param("f", m.fund_id())
        .param("d", v.asOf())
        .param("seq", m.batch_seq())
        .param("kind", m.batch_kind())
        .param("cnt", m.record_count())
        .param("hash", m.content_hash())
        .param("schema", m.schema_version())
        .param("prod", ts(m.produced_at()))
        .update();
    evaluateCorrections(m.source_id(), m.fund_id(), v.asOf());
    String status = evaluateBatch(m.source_id(), m.fund_id(), v.asOf(), m.batch_id());
    String sourceState = evaluateSource(m.source_id(), m.fund_id(), v.asOf());
    Map<String, String> sourceStates = new HashMap<>();
    sourceStates.put(m.source_id(), sourceState);
    evaluateTriggers(m.fund_id(), v.asOf(), m.source_id(), sourceStates);
    metricBatch(status);
  }

  public void evaluateCutoffs(int lookbackDays) {
    LocalDate today = LocalDate.now(clock.withZone(ZoneOffset.UTC));
    for (FundSources fund : expected.funds())
      for (int back = lookbackDays; back >= 0; back--) {
        LocalDate date = today.minusDays(back);
        if (!isBusinessDay(date)) continue;
        Instant cutoff = date.atTime(fund.cutoff()).toInstant(ZoneOffset.UTC);
        if (clock.instant().isBefore(cutoff)) continue;
        transactions.executeWithoutResult(status -> evaluateCutoff(fund, date));
      }
  }

  private void evaluateCutoff(FundSources fund, LocalDate date) {
    fundLock.acquire(fund.fundId());
    Map<String, String> sourceStates = new HashMap<>();
    fund.reconTypes().values().stream().flatMap(Collection::stream).distinct()
        .forEach(source -> sourceStates.put(source, evaluateSource(source, fund.fundId(), date)));
    for (var recon : fund.reconTypes().entrySet()) {
      Map<String, String> states = new TreeMap<>();
      for (String source : recon.getValue())
        states.put(source, sourceStates.get(source));
      if (states.values().stream().allMatch("COMPLETE"::equals)) {
        continue;
      }
      boolean completeTrigger =
          jdbc.sql(
                  "SELECT EXISTS(SELECT 1 FROM run_trigger WHERE fund_id=:f AND recon_type=:t AND"
                      + " as_of_date=:d AND kind='COMPLETE')")
              .param("f", fund.fundId())
              .param("t", recon.getKey())
              .param("d", date)
              .query(Boolean.class)
              .single();
      if (completeTrigger) continue;
      for (var state : states.entrySet())
        if (!"COMPLETE".equals(state.getValue())) {
          raiseIssue(
              "COMPLETENESS",
              state.getKey(),
              fund.fundId(),
              date,
              recon.getKey(),
              null,
              "completeness|"
                  + fund.fundId()
                  + "|"
                  + recon.getKey()
                  + "|"
                  + state.getKey()
                  + "|"
                  + date,
              List.of(),
              Map.of(
                  "recon_type",
                  recon.getKey(),
                  "source",
                  state.getKey(),
                  "state",
                  state.getValue()));
        }
      List<Unmanifested> undeclared =
          jdbc.sql(
                  "SELECT DISTINCT im.source_id,im.batch_id::text FROM ingest_message im LEFT JOIN"
                      + " batch_manifest bm ON bm.batch_id=im.batch_id WHERE im.fund_id=:f AND"
                      + " im.as_of_date=:d AND bm.batch_id IS NULL")
              .param("f", fund.fundId())
              .param("d", date)
              .query((rs, n) -> new Unmanifested(rs.getString(1), rs.getString(2)))
              .list();
      for (Unmanifested item : undeclared) {
        raiseIssue(
            "MANIFEST_MISMATCH",
            item.source,
            fund.fundId(),
            date,
            null,
            UUID.fromString(item.batch),
            "batch|" + item.batch,
            List.of(),
            Map.of("reason", "UNDECLARED_BATCH"));
        List<String> lateIds =
            jdbc.sql(
                    "SELECT message_id::text FROM ingest_message WHERE source_id=:source AND"
                        + " fund_id=:fund AND as_of_date=:date AND batch_id=CAST(:batch AS uuid)"
                        + " AND late ORDER BY message_id")
                .param("source", item.source)
                .param("fund", fund.fundId())
                .param("date", date)
                .param("batch", item.batch)
                .query(String.class)
                .list();
        for (String messageId : lateIds) {
          postCloseExceptions.recordLate(
              fund.fundId(),
              item.source,
              date,
              UUID.fromString(item.batch),
              UUID.fromString(messageId),
              true);
        }
      }
      List<ContentHash.MessageDigestRow> messages =
          jdbc.sql(
                  "SELECT message_id::text,payload_sha256 FROM ingest_message "
                      + "WHERE fund_id=:f AND as_of_date=:d AND source_id IN (:sources) "
                      + "ORDER BY message_id,source_id")
              .param("f", fund.fundId())
              .param("d", date)
              .param("sources", recon.getValue())
              .query((rs, n) -> new ContentHash.MessageDigestRow(rs.getString(1), rs.getString(2)))
              .list();
      insertTrigger(
          fund.fundId(),
          recon.getKey(),
          date,
          "CUTOFF_INCOMPLETE",
          ContentHash.batch(messages),
          states);
    }
    evaluateTriggers(fund.fundId(), date, null, sourceStates);
  }

  public Map<String, String> sourceStates(String fund, LocalDate date) {
    FundSources cfg = expected.fund(fund);
    if (cfg == null) throw new IllegalArgumentException("unknown fund: " + fund);
    TreeSet<String> sources = new TreeSet<>();
    cfg.reconTypes().values().forEach(sources::addAll);
    Map<String, String> result = new LinkedHashMap<>();
    for (String source : sources) result.put(source, evaluateSource(source, fund, date));
    return result;
  }

  public List<Map<String, Object>> openBlockingIssues(String fund, LocalDate date) {
    return jdbc.sql(
            "SELECT"
                + " code,source_id,recon_type,batch_id::text,scope_key,message_ids::text,details::text"
                + " FROM ingest_issue WHERE fund_id=:f AND as_of_date=:d AND status='OPEN' ORDER BY"
                + " code,scope_key")
        .param("f", fund)
        .param("d", date)
        .query(
            (rs, n) ->
                Map.<String, Object>of(
                    "code",
                    rs.getString(1),
                    "source",
                    rs.getString(2),
                    "reconType",
                    Objects.toString(rs.getString(3), ""),
                    "batchId",
                    Objects.toString(rs.getString(4), ""),
                    "scopeKey",
                    rs.getString(5),
                    "messageIds",
                    parseJson(rs.getString(6)),
                    "details",
                    parseJson(rs.getString(7))))
        .list();
  }

  public List<String> pendingInputReasons(String fund, String reconType, LocalDate date) {
    FundSources cfg = expected.fund(fund);
    if (cfg == null) throw new IllegalArgumentException("unknown fund: " + fund);
    List<String> required = cfg.reconTypes().get(reconType);
    if (required == null) throw new IllegalArgumentException("unknown recon type: " + reconType);
    List<String> reasons = new ArrayList<>();
    for (String source : required) {
      String state = evaluateSource(source, fund, date);
      if (!"COMPLETE".equals(state)) reasons.add(source + ":" + state);
    }
    for (Map<String, Object> issue : openBlockingIssues(fund, date))
      if (required.contains(issue.get("source")))
        reasons.add(issue.get("code") + ":" + issue.get("source"));
    return reasons.stream().distinct().sorted().toList();
  }

  private void insertStaging(ValidatedFeed f, int partition, long offset, boolean late) {
    var m = f.message();
    JsonNode p = f.payload();
    String table;
    String fields;
    List<Object> vals = new ArrayList<>();
    switch (m.record_type()) {
      case "POSITION", "HOLDING" -> {
        table = "staging_position";
        fields = "account_id,security_id,currency,quantity,price";
        vals.add(text(p, "account_id"));
        vals.add(text(p, "security_id"));
        vals.add(text(p, "currency"));
        vals.add(number(p, "quantity"));
        vals.add(number(p, "price"));
      }
      case "TRADE_ALLOCATION", "TRADE_CONFIRM" -> {
        table = "staging_trade";
        fields =
            "account_id,security_id,currency,trade_id,block_id,side,trade_date,settlement_date,quantity,price,settlement_cash,trade_time,lot_ref";
        for (String k :
            List.of("account_id", "security_id", "currency", "trade_id", "block_id", "side"))
          vals.add(text(p, k));
        for (String k : List.of("trade_date", "settlement_date")) vals.add(date(p, k));
        for (String k : List.of("quantity", "price", "settlement_cash")) vals.add(number(p, k));
        vals.add(instant(p, "trade_time"));
        vals.add(text(p, "lot_ref"));
      }
      case "CASH_BALANCE" -> {
        table = "staging_cash_balance";
        fields = "account_id,currency,opening_balance,closing_balance";
        vals.add(text(p, "account_id"));
        vals.add(text(p, "currency"));
        vals.add(number(p, "opening_balance"));
        vals.add(number(p, "closing_balance"));
      }
      case "CASH_MOVEMENT" -> {
        table = "staging_cash_movement";
        fields = "account_id,currency,movement_id,value_date,signed_amount,movement_type,reference";
        vals.add(text(p, "account_id"));
        vals.add(text(p, "currency"));
        vals.add(text(p, "movement_id"));
        vals.add(date(p, "value_date"));
        vals.add(number(p, "signed_amount"));
        vals.add(text(p, "movement_type"));
        vals.add(text(p, "reference"));
      }
      case "IBOR_LOT", "ABOR_LOT" -> {
        table = m.record_type().equals("IBOR_LOT") ? "staging_ibor_lot" : "staging_abor_lot";
        fields = "account_id,security_id,currency,lot_id,open_trade_date,open_trade_time,open_seq,open_qty,unit_cost,remaining_qty,relieved_qty_today,lot_status";
        for (String k : List.of("account_id", "security_id", "currency", "lot_id")) vals.add(text(p, k));
        vals.add(date(p, "open_trade_date"));
        vals.add(instant(p, "open_trade_time"));
        vals.add(p.hasNonNull("open_seq") ? p.get("open_seq").longValue() : null);
        for (String k : List.of("open_qty", "unit_cost", "remaining_qty", "relieved_qty_today")) vals.add(number(p, k));
        vals.add(text(p, "status"));
      }
      case "IBOR_VALUATION" -> {
        table = "staging_ibor_valuation";
        fields = "account_id,security_id,currency,price,price_source,price_time,fx_to_usd,accrued_interest,day_count";
        for (String k : List.of("account_id", "security_id", "currency")) vals.add(text(p, k));
        vals.add(number(p, "price")); vals.add(text(p, "price_source")); vals.add(instant(p, "price_time"));
        vals.add(number(p, "fx_to_usd")); vals.add(number(p, "accrued_interest")); vals.add(text(p, "day_count"));
      }
      case "ABOR_POSITION" -> {
        table = "staging_abor_position";
        fields = "account_id,security_id,currency,quantity,book_cost,price,price_source,price_time,fx_to_usd,accrued_interest,day_count";
        for (String k : List.of("account_id", "security_id", "currency")) vals.add(text(p, k));
        vals.add(number(p, "quantity")); vals.add(number(p, "book_cost")); vals.add(number(p, "price"));
        vals.add(text(p, "price_source")); vals.add(instant(p, "price_time")); vals.add(number(p, "fx_to_usd"));
        vals.add(number(p, "accrued_interest")); vals.add(text(p, "day_count"));
      }
      default -> throw new InvalidMessageException("unsupported record type");
    }
    List<String> valueNames = new ArrayList<>();
    for (int i = 0; i < vals.size(); i++) valueNames.add(":v" + i);
    String sql =
        "INSERT INTO "
            + table
            + "(source_id,message_id,fund_id,as_of_date,"
            + fields
            + ",raw_payload,payload_sha256,topic,partition_no,message_offset,late) VALUES"
            + " (:s,:id,:f,:d,"
            + String.join(",", valueNames)
            + ",CAST(:raw AS jsonb),:sha,:topic,:part,:off,:late)";
    var spec =
        jdbc.sql(sql)
            .param("s", m.source_id())
            .param("id", m.message_id())
            .param("f", m.fund_id())
            .param("d", f.asOf());
    for (int i = 0; i < vals.size(); i++) spec.param("v" + i, vals.get(i));
    spec.param("raw", CanonicalJson.canonicalize(f.payload()))
        .param("sha", f.payloadSha())
        .param("topic", f.topic())
        .param("part", partition)
        .param("off", offset)
        .param("late", late)
        .update();
  }

  private static String text(JsonNode p, String k) {
    return p.hasNonNull(k) ? p.get(k).asText() : null;
  }

  private static Object number(JsonNode p, String k) {
    return p.hasNonNull(k) ? p.get(k).decimalValue() : null;
  }

  private static Object date(JsonNode p, String k) {
    return p.hasNonNull(k) ? LocalDate.parse(p.get(k).asText()) : null;
  }

  private static Object instant(JsonNode p, String k) {
    return p.hasNonNull(k) ? java.sql.Timestamp.from(java.time.Instant.parse(p.get(k).asText())) : null;
  }

  private String evaluateBatch(String source, String fund, LocalDate date, UUID batch) {
    ManifestRow manifest =
        jdbc.sql(
                "SELECT"
                    + " source_id,fund_id,as_of_date,batch_seq,batch_kind,record_count,content_hash,schema_version,produced_at"
                    + " FROM batch_manifest WHERE batch_id=:id")
            .param("id", batch)
            .query(
                (rs, n) ->
                    new ManifestRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getDate(3).toLocalDate(),
                        rs.getInt(4),
                        rs.getString(5),
                        rs.getLong(6),
                        rs.getString(7),
                        rs.getInt(8),
                        rs.getTimestamp(9).toInstant(),
                        batch.toString()))
            .optional()
            .orElse(null);
    if (manifest == null) return "RECEIVED";
    List<MessageRow> rows =
        jdbc.sql(
                "SELECT"
                    + " message_id::text,payload_sha256,source_id,fund_id,as_of_date,record_type,action"
                    + " FROM ingest_message WHERE batch_id=:id ORDER BY message_id")
            .param("id", batch)
            .query(
                (rs, n) ->
                    new MessageRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getString(4),
                        rs.getDate(5).toLocalDate(),
                        rs.getString(6),
                        rs.getString(7)))
            .list();
    boolean field =
        rows.stream()
            .anyMatch(
                x -> !x.source.equals(source) || !x.fund.equals(fund) || !x.date.equals(date));
    long count = rows.size();
    String status;
    String reason = null;
    if (field) {
      status = "MISMATCH";
      reason = "FIELD_MISMATCH";
    } else if (count > manifest.count) {
      status = "MISMATCH";
      reason = "EXTRA_RECORDS";
    } else if (count < manifest.count) {
      status = "RECEIVED";
      reason = "INCOMPLETE";
    } else if (!ContentHash.batch(
            rows.stream().map(x -> new ContentHash.MessageDigestRow(x.id, x.sha)).toList())
        .equals(manifest.hash)) {
      status = "MISMATCH";
      reason = "HASH_MISMATCH";
    } else {
      status = "COMPLETE";
    }
    jdbc.sql("UPDATE batch_manifest SET status=:s WHERE batch_id=:id")
        .param("s", status)
        .param("id", batch)
        .update();
    String scope = "batch|" + batch;
    if ("COMPLETE".equals(status)) clearIncompleteManifestIssue(fund, date, scope);
    else if (reason != null)
      raiseIssue(
          "MANIFEST_MISMATCH",
          source,
          fund,
          date,
          null,
          batch,
          scope,
          rows.stream().map(x -> x.id).toList(),
          Map.of("reason", reason, "received", count, "expected", manifest.count));
    return status;
  }

  private void evaluateCorrections(String source, String fund, LocalDate date) {
    List<CorrectionRow> rows =
        jdbc.sql(
                "SELECT"
                    + " message_id::text,record_type,corrects::text,action,batch_id::text,source_id,fund_id,as_of_date"
                    + " FROM ingest_message WHERE source_id=:s AND fund_id=:f AND as_of_date=:d"
                    + " ORDER BY message_id")
            .param("s", source)
            .param("f", fund)
            .param("d", date)
            .query(
                (rs, n) ->
                    new CorrectionRow(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getString(3),
                        rs.getString(4),
                        rs.getString(5),
                        rs.getString(6),
                        rs.getString(7),
                        rs.getDate(8).toLocalDate()))
            .list();
    Map<String, CorrectionRow> byId = new HashMap<>();
    rows.forEach(r -> byId.put(r.id, r));
    Map<String, List<CorrectionRow>> children = new HashMap<>();
    Set<String> unknownOriginalCorrections = new TreeSet<>();
    boolean conflict = false;
    for (CorrectionRow r : rows) {
      if (r.action == null) continue;
      ManifestInfo batch = manifestInfo(r.batchId);
      if (batch != null
          && !EnvelopeRules.validForBatch(
              r.action,
              r.corrects == null ? null : UUID.fromString(r.corrects),
              batch.kind,
              batch.seq)) conflict = true;
      if (r.corrects != null) {
        CorrectionRow original = byId.get(r.corrects);
        if (original == null)
          original =
              jdbc.sql(
                      "SELECT"
                          + " message_id::text,record_type,corrects::text,action,batch_id::text,source_id,fund_id,as_of_date"
                          + " FROM ingest_message WHERE message_id=CAST(:id AS uuid) ORDER BY"
                          + " received_at LIMIT 1")
                  .param("id", r.corrects)
                  .query(
                      (rs, n) ->
                          new CorrectionRow(
                              rs.getString(1),
                              rs.getString(2),
                              rs.getString(3),
                              rs.getString(4),
                              rs.getString(5),
                              rs.getString(6),
                              rs.getString(7),
                              rs.getDate(8).toLocalDate()))
                  .optional()
                  .orElse(null);
        if (original == null) {
          unknownOriginalCorrections.add(r.id);
          continue;
        }
        if (!original.source.equals(r.source)
            || !original.fund.equals(r.fund)
            || !original.date.equals(r.date)
            || !original.type.equals(r.type)) conflict = true;
        List<CorrectionRow> allChildren =
            jdbc.sql(
                    "SELECT"
                        + " message_id::text,record_type,corrects::text,action,batch_id::text,source_id,fund_id,as_of_date"
                        + " FROM ingest_message WHERE corrects=CAST(:id AS uuid)")
                .param("id", r.corrects)
                .query(
                    (rs, n) ->
                        new CorrectionRow(
                            rs.getString(1),
                            rs.getString(2),
                            rs.getString(3),
                            rs.getString(4),
                            rs.getString(5),
                            rs.getString(6),
                            rs.getString(7),
                            rs.getDate(8).toLocalDate()))
                .list();
        children.put(r.corrects, allChildren);
      }
    }
    if (children.values().stream().anyMatch(c -> c.size() > 1)) conflict = true;
    for (CorrectionRow r : rows) {
      Set<String> seen = new HashSet<>();
      CorrectionRow cur = r;
      while (cur != null && cur.corrects != null) {
        if (!seen.add(cur.id)) {
          conflict = true;
          break;
        }
        cur = byId.get(cur.corrects);
      }
    }
    String scope = source + "|" + fund + "|" + date;
    if (!unknownOriginalCorrections.isEmpty())
      raiseIssue(
          "ORPHAN_CORRECTION",
          source,
          fund,
          date,
          null,
          null,
          scope,
          List.copyOf(unknownOriginalCorrections),
          Map.of("reason", "UNKNOWN_ORIGINAL"));
    else clearIssue("ORPHAN_CORRECTION", fund, date, scope);
    if (conflict)
      raiseIssue(
          "CORRECTION_CONFLICT",
          source,
          fund,
          date,
          null,
          null,
          scope,
          rows.stream().filter(r -> r.action != null).map(r -> r.id).toList(),
          Map.of("reason", "SCOPE_FORK_CYCLE_OR_BATCH_KIND"));
  }

  private ManifestInfo manifestInfo(String id) {
    return jdbc.sql(
            "SELECT batch_kind,batch_seq FROM batch_manifest WHERE batch_id=CAST(:id AS uuid)")
        .param("id", id)
        .query((rs, n) -> new ManifestInfo(rs.getString(1), rs.getInt(2)))
        .optional()
        .orElse(null);
  }

  private String evaluateSource(String source, String fund, LocalDate date) {
    meters.counter("crw.ingest.source.evaluations", "source", source).increment();
    List<Integer> seqs =
        jdbc.sql(
                "SELECT batch_seq FROM batch_manifest WHERE source_id=:s AND fund_id=:f AND"
                    + " as_of_date=:d ORDER BY batch_seq")
            .param("s", source)
            .param("f", fund)
            .param("d", date)
            .query(Integer.class)
            .list();
    if (seqs.isEmpty()) return "MISSING";
    int max = seqs.getLast();
    boolean gap = false;
    for (int i = 1; i <= max; i++)
      if (!seqs.contains(i)) {
        gap = true;
        break;
      }
    String scope = source + "|" + fund + "|" + date;
    if (gap)
      raiseIssue(
          "BATCH_SEQUENCE_GAP",
          source,
          fund,
          date,
          null,
          null,
          scope,
          List.of(),
          Map.of("maxSequence", max));
    else clearIssue("BATCH_SEQUENCE_GAP", fund, date, scope);
    if (gap) return "GAP";
    long incomplete =
        jdbc.sql(
                "SELECT count(*) FROM batch_manifest WHERE source_id=:s AND fund_id=:f AND"
                    + " as_of_date=:d AND status<>'COMPLETE'")
            .param("s", source)
            .param("f", fund)
            .param("d", date)
            .query(Long.class)
            .single();
    return incomplete == 0 ? "COMPLETE" : "INCOMPLETE";
  }

  private void evaluateTriggers(
      String fund, LocalDate date, String changedSource, Map<String, String> evaluatedStates) {
    FundSources cfg = expected.fund(fund);
    if (cfg == null) return;
    for (var entry : cfg.reconTypes().entrySet()) {
      if (changedSource != null && !entry.getValue().contains(changedSource)) continue;
      Map<String, String> states = new TreeMap<>();
      for (String s : entry.getValue()) {
        String state = evaluatedStates.get(s);
        states.put(s, state == null ? evaluateSource(s, fund, date) : state);
      }
      if (states.values().stream().allMatch("COMPLETE"::equals)) {
        List<ContentHash.MessageDigestRow> rows =
            jdbc.sql(
                    "SELECT message_id::text,payload_sha256 FROM ingest_message WHERE fund_id=:f"
                        + " AND as_of_date=:d AND source_id IN (:sources) ORDER BY"
                        + " message_id,source_id")
                .param("f", fund)
                .param("d", date)
                .param("sources", entry.getValue())
                .query(
                    (rs, n) -> new ContentHash.MessageDigestRow(rs.getString(1), rs.getString(2)))
                .list();
        String digest = ContentHash.batch(rows);
        insertTrigger(fund, entry.getKey(), date, "COMPLETE", digest, states);
      }
    }
  }

  private void insertTrigger(
      String fund,
      String type,
      LocalDate date,
      String kind,
      String digest,
      Map<String, String> states) {
    jdbc.sql(
            "INSERT INTO"
                + " run_trigger(id,fund_id,recon_type,as_of_date,kind,input_digest,source_states)"
                + " VALUES (:id,:f,:t,:d,:k,:h,CAST(:s AS jsonb)) ON"
                + " CONFLICT(fund_id,recon_type,as_of_date,kind,input_digest) DO NOTHING")
        .param("id", UUID.randomUUID())
        .param("f", fund)
        .param("t", type)
        .param("d", date)
        .param("k", kind)
        .param("h", digest)
        .param("s", toJson(states))
        .update();
  }

  private boolean isLate(String fund, LocalDate date, String source) {
    FundSources f = expected.fund(fund);
    if (f == null) return false;
    List<String> types =
        f.reconTypes().entrySet().stream()
            .filter(e -> e.getValue().contains(source))
            .map(Map.Entry::getKey)
            .toList();
    if (types.isEmpty()) return false;
    return jdbc.sql(
            "SELECT EXISTS(SELECT 1 FROM close c JOIN close_version cv ON cv.close_id=c.id WHERE"
                + " c.fund_id=:f AND c.as_of_date=:d AND c.recon_type IN (:types) AND"
                + " cv.status='LOCKED')")
        .param("f", fund)
        .param("d", date)
        .param("types", types)
        .query(Boolean.class)
        .single();
  }

  private void raiseIssue(
      String code,
      String source,
      String fund,
      LocalDate date,
      String type,
      UUID batch,
      String scope,
      List<String> ids,
      Map<String, Object> details) {
    jdbc.sql(
            "INSERT INTO"
                + " ingest_issue(id,code,severity,source_id,fund_id,as_of_date,recon_type,batch_id,scope_key,message_ids,details,status)"
                + " VALUES (:id,:c,'BLOCKING',:s,:f,:d,:t,:b,:scope,CAST(:ids AS"
                + " jsonb),CAST(:details AS jsonb),'OPEN') ON CONFLICT(code,scope_key) WHERE"
                + " status='OPEN' DO UPDATE SET"
                + " message_ids=EXCLUDED.message_ids,details=EXCLUDED.details")
        .param("id", UUID.randomUUID())
        .param("c", code)
        .param("s", source)
        .param("f", fund)
        .param("d", date)
        .param("t", type)
        .param("b", batch)
        .param("scope", scope)
        .param("ids", toJson(ids))
        .param("details", toJson(details))
        .update();
  }

  private void clearIssue(String code, String fund, LocalDate date, String exactScope) {
    jdbc.sql(
            "UPDATE ingest_issue SET status='CLEARED',cleared_at=:now WHERE code=:c AND fund_id=:f"
                + " AND as_of_date=:d AND status='OPEN' AND (scope_key=:scope OR"
                + " starts_with(scope_key,:prefix))")
        .param("now", ts(Instant.now(clock)))
        .param("c", code)
        .param("f", fund)
        .param("d", date)
        .param("scope", exactScope)
        .param("prefix", exactScope)
        .update();
  }

  private void clearCompleteness(String fund, LocalDate date, String source) {
    jdbc.sql(
            "UPDATE ingest_issue SET status='CLEARED',cleared_at=:now WHERE code='COMPLETENESS' AND"
                + " fund_id=:f AND as_of_date=:d AND source_id=:s AND status='OPEN'")
        .param("now", ts(Instant.now(clock)))
        .param("f", fund)
        .param("d", date)
        .param("s", source)
        .update();
  }

  private void clearIncompleteManifestIssue(String fund, LocalDate date, String scope) {
    jdbc.sql(
            "UPDATE ingest_issue SET status='CLEARED',cleared_at=:now WHERE"
                + " code='MANIFEST_MISMATCH' AND fund_id=:f AND as_of_date=:d AND scope_key=:scope"
                + " AND status='OPEN' AND details->>'reason' IN ('INCOMPLETE','UNDECLARED_BATCH')")
        .param("now", ts(Instant.now(clock)))
        .param("f", fund)
        .param("d", date)
        .param("scope", scope)
        .update();
  }

  private void recordManifestConflict(
      IngestMessages.Manifest m, ValidatedManifest v, String reason) {
    jdbc.sql(
            "INSERT INTO"
                + " manifest_conflict(source_id,fund_id,as_of_date,batch_seq,batch_id,raw_manifest,reason)"
                + " VALUES (:s,:f,:d,:seq,:id,CAST(:raw AS jsonb),:r)")
        .param("s", m.source_id())
        .param("f", m.fund_id())
        .param("d", v.asOf())
        .param("seq", m.batch_seq())
        .param("id", m.batch_id())
        .param("raw", v.canonicalMessage())
        .param("r", reason)
        .update();
  }

  private static boolean manifestMatches(
      ManifestRow old, IngestMessages.Manifest m, LocalDate date) {
    return old.source.equals(m.source_id())
        && old.fund.equals(m.fund_id())
        && old.date.equals(date)
        && old.seq == m.batch_seq()
        && old.kind.equals(m.batch_kind())
        && old.count == m.record_count()
        && old.hash.equals(m.content_hash())
        && old.schema == m.schema_version()
        && old.producedAt.equals(m.produced_at());
  }

  private static String identityHash(
      String type, String fund, String date, String batch, String action, String corrects) {
    var n = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
    n.put("record_type", type);
    n.put("fund_id", fund);
    n.put("as_of_date", date);
    n.put("batch_id", batch);
    if (action == null) n.putNull("action");
    else n.put("action", action);
    if (corrects == null) n.putNull("corrects");
    else n.put("corrects", corrects);
    return ContentHash.sha256(CanonicalJson.canonicalize(n));
  }

  private String toJson(Object x) {
    try {
      return json.writeValueAsString(x);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private JsonNode parseJson(String text) {
    try {
      return json.readTree(text);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private boolean isBusinessDay(LocalDate date) {
    return calendar.isBusinessDay(date);
  }

  private void metric(String source, String outcome) {
    meters.counter("crw.ingest.messages", "source", source, "outcome", outcome).increment();
  }

  private void metricBatch(String status) {
    meters.counter("crw.ingest.batches", "status", status).increment();
  }

  private record ManifestInfo(String kind, int seq) {}

  private record Existing(
      String type,
      String fund,
      LocalDate date,
      String batch,
      String action,
      String corrects,
      String sha) {}

  private record MessageRow(
      String id,
      String sha,
      String source,
      String fund,
      LocalDate date,
      String type,
      String action) {}

  private record CorrectionRow(
      String id,
      String type,
      String corrects,
      String action,
      String batchId,
      String source,
      String fund,
      LocalDate date) {}

  private record Unmanifested(String source, String batch) {}

  /**
   * Review fix: the PostgreSQL JDBC driver cannot bind java.time.Instant; bind timestamptz values
   * as UTC OffsetDateTime.
   */
  private static OffsetDateTime ts(Instant i) {
    return i == null ? null : i.atOffset(ZoneOffset.UTC);
  }

  private record ManifestRow(
      String source,
      String fund,
      LocalDate date,
      int seq,
      String kind,
      long count,
      String hash,
      int schema,
      Instant producedAt,
      String batchId) {
    ManifestRow(
        String source,
        String fund,
        LocalDate date,
        int seq,
        String kind,
        long count,
        String hash,
        int schema,
        Instant producedAt) {
      this(source, fund, date, seq, kind, count, hash, schema, producedAt, null);
    }
  }
}
