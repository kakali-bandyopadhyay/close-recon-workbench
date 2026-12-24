package dev.closerecon.service.api;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.signoff.Action;
import dev.closerecon.core.signoff.Actor;
import dev.closerecon.core.signoff.Role;
import dev.closerecon.service.ingest.IngestStatusQuery;
import dev.closerecon.service.reference.MatcherBuildInfo;
import dev.closerecon.service.reference.ReferenceSnapshots;
import dev.closerecon.service.runs.RunService;
import dev.closerecon.service.runs.EffectiveBreakTiming;
import dev.closerecon.service.signoff.AuditChainVerifier;
import dev.closerecon.service.signoff.CloseTransitionService;
import dev.closerecon.service.signoff.PostCloseExceptionService;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/api/v1")
public class ReconController {
  private static final ObjectMapper DETAILS_MAPPER =
      new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
  private final JdbcClient jdbc;
  private final RunService runs;
  private final IngestStatusQuery ingest;
  private final ReferenceSnapshots snapshots;
  private final MatcherBuildInfo buildInfo;
  private final BusinessCalendar calendar;
  private final CloseTransitionService closeTransitions;
  private final PostCloseExceptionService postCloseExceptions;
  private final AuditChainVerifier auditVerifier;
  private final EffectiveBreakTiming breakTiming;

  public ReconController(
      JdbcClient jdbc,
      RunService runs,
      IngestStatusQuery ingest,
      ReferenceSnapshots snapshots,
      MatcherBuildInfo buildInfo,
      BusinessCalendar calendar,
      CloseTransitionService closeTransitions,
      PostCloseExceptionService postCloseExceptions,
      AuditChainVerifier auditVerifier,
      EffectiveBreakTiming breakTiming) {
    this.jdbc = jdbc;
    this.runs = runs;
    this.ingest = ingest;
    this.snapshots = snapshots;
    this.buildInfo = buildInfo;
    this.calendar = calendar;
    this.closeTransitions = closeTransitions;
    this.postCloseExceptions = postCloseExceptions;
    this.auditVerifier = auditVerifier;
    this.breakTiming = breakTiming;
  }

  @GetMapping("/recon-runs/{id}")
  public Map<String, Object> run(@PathVariable String id) {
    Map<String, Object> row =
        jdbc.sql(
                "SELECT"
                    + " id,fund_id,recon_type,as_of_date,status,xref_snapshot_id,fx_snapshot_id,"
                    + "calendar_snapshot_id,expected_sources_snapshot_id,match_rules_snapshot_id,"
                    + "matcher_build_id,git_commit,input_digest,trigger_id"
                    + " FROM recon_run WHERE id=:id")
            .param("id", id)
            .query(this::runMap)
            .optional()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Run not found"));
    List<Map<String, Object>> summary =
        jdbc.sql(
                "SELECT severity,count(*) AS result_count FROM dq_result WHERE run_id=:id GROUP BY"
                    + " severity ORDER BY severity")
            .param("id", id)
            .query(
                (rs, n) ->
                    Map.<String, Object>of("severity", rs.getString(1), "count", rs.getLong(2)))
            .list();
    row.put("dqSummary", summary);
    return row;
  }

  @GetMapping("/dq-results")
  public List<Map<String, Object>> dqResults(
      @RequestParam(required = false) String fundId,
      @RequestParam(required = false) LocalDate asOfDate,
      @RequestParam(required = false) String reconType,
      @RequestParam(required = false) String runId) {
    return jdbc.sql(
            "SELECT"
                + " id,run_id,fund_id,as_of_date,recon_type,origin,code,severity,item_count,sample_ids,details"
                + " FROM dq_result WHERE (CAST(:fund AS varchar) IS NULL OR fund_id=:fund) AND"
                + " (CAST(:date AS date) IS NULL OR as_of_date=:date) AND (CAST(:type AS varchar)"
                + " IS NULL OR recon_type=:type) AND (CAST(:run AS varchar) IS NULL OR run_id=:run)"
                + " ORDER BY code,id")
        .param("fund", fundId)
        .param("date", asOfDate)
        .param("type", reconType)
        .param("run", runId)
        .query(
            (rs, n) -> {
              Map<String, Object> result = new LinkedHashMap<>();
              result.put("id", rs.getObject("id", UUID.class));
              result.put("runId", rs.getString("run_id"));
              result.put("fundId", rs.getString("fund_id"));
              result.put("asOfDate", rs.getDate("as_of_date").toLocalDate());
              result.put("reconType", rs.getString("recon_type"));
              result.put("origin", rs.getString("origin"));
              result.put("code", rs.getString("code"));
              result.put("severity", rs.getString("severity"));
              result.put("count", rs.getLong("item_count"));
              result.put("sampleIds", rs.getObject("sample_ids"));
              result.put("details", rs.getObject("details"));
              return result;
            })
        .list();
  }

  @GetMapping("/ingest-status")
  public Map<String, Object> ingestStatus(
      @RequestParam String fundId, @RequestParam LocalDate asOfDate) {
    return Map.of(
        "sourceStates",
        ingest.sourceStates(fundId, asOfDate),
        "openIssues",
        ingest.openBlockingIssues(fundId, asOfDate));
  }

  @PostMapping("/recon-runs")
  @PreAuthorize("hasAnyRole('PREPARER','APPROVER')")
  public ResponseEntity<Map<String, Object>> createRun(@RequestBody CreateRunRequest request) {
    RunService.RunResult result =
        runs.createDirect(request.fundId(), request.reconType(), request.asOfDate());
    Map<String, Object> body = run(result.id());
    return ResponseEntity.status(result.created() ? HttpStatus.CREATED : HttpStatus.OK)
        .header(HttpHeaders.LOCATION, "/api/v1/recon-runs/" + result.id())
        .body(body);
  }

  @GetMapping("/closes")
  public List<Map<String, Object>> closes(
      @RequestParam String fundId,
      @RequestParam LocalDate asOfDate,
      @RequestParam String reconType) {
    return jdbc.sql(
            "SELECT c.id,c.fund_id,c.recon_type,c.as_of_date,v.version_no,v.status,v.run_id FROM"
                + " close c LEFT JOIN LATERAL (SELECT version_no,status,run_id FROM close_version"
                + " WHERE close_id=c.id ORDER BY version_no DESC LIMIT 1) v ON true WHERE"
                + " c.fund_id=:fund AND c.as_of_date=:date AND c.recon_type=:type ORDER BY"
                + " c.created_at")
        .param("fund", fundId)
        .param("date", asOfDate)
        .param("type", reconType)
        .query(
            (rs, n) ->
                map(
                    rs.getObject(1, UUID.class),
                    "id",
                    rs.getString(2),
                    "fundId",
                    rs.getString(3),
                    "reconType",
                    rs.getDate(4).toLocalDate(),
                    "asOfDate",
                    rs.getObject(5),
                    "version",
                    rs.getString(6),
                    "status",
                    rs.getString(7),
                    "runId"))
        .list();
  }

  @GetMapping("/closes/{id}")
  public ResponseEntity<Map<String, Object>> close(
      @PathVariable UUID id, @RequestParam(required = false) Integer version) {
    Map<String, Object> row =
        jdbc.sql(
                "SELECT"
                    + " c.id,c.fund_id,c.recon_type,c.as_of_date,v.version_no,v.run_id,v.status,v.preparer,v.reviewer,v.approver,v.version"
                    + " FROM close c JOIN LATERAL (SELECT * FROM close_version WHERE close_id=c.id"
                    + " AND (CAST(:version AS integer) IS NULL OR version_no=:version) ORDER BY"
                    + " (status='LOCKED') DESC,version_no DESC LIMIT 1) v ON true WHERE c.id=:id")
            .param("version", version)
            .param("id", id)
            .query(
                (rs, n) ->
                    map(
                        rs.getObject(1, UUID.class),
                        "id",
                        rs.getString(2),
                        "fundId",
                        rs.getString(3),
                        "reconType",
                        rs.getDate(4).toLocalDate(),
                        "asOfDate",
                        rs.getInt(5),
                        "versionNo",
                        rs.getString(6),
                        "runId",
                        rs.getString(7),
                        "status",
                        rs.getString(8),
                        "preparer",
                        rs.getString(9),
                        "reviewer",
                        rs.getString(10),
                        "approver",
                        rs.getLong(11),
                        "etagVersion"))
            .optional()
            .orElseThrow(
                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Close version not found"));
    return ResponseEntity.ok().eTag("\"" + row.get("etagVersion") + "\"").body(row);
  }

  @PostMapping("/closes/{id}/transitions")
  @PreAuthorize("hasAnyRole('PREPARER','REVIEWER','APPROVER')")
  public ResponseEntity<Map<String, Object>> transition(
      @PathVariable UUID id,
      @RequestBody TransitionRequest request,
      @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
      Authentication authentication) {
    Action action = Action.valueOf(request.action());
    if (action == Action.LOCK || action == Action.MARK_STALE) {
      throw new ResponseStatusException(HttpStatus.FORBIDDEN, "System-only close action");
    }
    var result =
        closeTransitions.transition(
            id, request.versionNo(), action, request.comment(), ifMatch, actor(authentication));
    return ResponseEntity.ok()
        .eTag("\"" + result.etagVersion() + "\"")
        .body(
            map(
                result.versionNo(),
                "versionNo",
                result.status(),
                "status",
                result.etagVersion(),
                "etagVersion"));
  }

  @PostMapping("/closes/{id}/reopen")
  @PreAuthorize("hasRole('APPROVER')")
  public ResponseEntity<Map<String, Object>> reopen(
      @PathVariable UUID id,
      @RequestBody ReopenRequest request,
      @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
      Authentication authentication) {
    var result = closeTransitions.reopen(id, request.reason(), ifMatch, actor(authentication));
    return ResponseEntity.ok()
        .eTag("\"" + result.etagVersion() + "\"")
        .body(
            map(
                result.versionNo(),
                "versionNo",
                result.status(),
                "status",
                result.etagVersion(),
                "etagVersion"));
  }

  @GetMapping("/closes/{id}/audit")
  public List<Map<String, Object>> audit(@PathVariable UUID id) {
    return jdbc.sql(
            "SELECT id,version_no,from_state,to_state,actor,role,occurred_at,comment,prev_hash,hash"
                + " FROM audit_event WHERE close_id=:id ORDER BY id")
        .param("id", id)
        .query(
            (rs, n) ->
                map(
                    rs.getLong(1),
                    "id",
                    rs.getObject(2),
                    "versionNo",
                    rs.getString(3),
                    "fromState",
                    rs.getString(4),
                    "toState",
                    rs.getString(5),
                    "actor",
                    rs.getString(6),
                    "role",
                    rs.getObject(7),
                    "occurredAt",
                    rs.getString(8),
                    "comment",
                    rs.getString(9),
                    "previousHash",
                    rs.getString(10),
                    "hash"))
        .list();
  }

  @GetMapping("/closes/{id}/audit/verify")
  public Map<String, Object> verifyAudit(@PathVariable UUID id) {
    return auditVerifier.verify(id);
  }

  @GetMapping("/post-close-exceptions")
  public List<Map<String, Object>> postCloseExceptions(
      @RequestParam(required = false) UUID closeId, @RequestParam(required = false) String status) {
    return postCloseExceptions.list(closeId, status);
  }

  @GetMapping("/post-close-exceptions/{id}")
  public Map<String, Object> postCloseException(@PathVariable UUID id) {
    return postCloseExceptions.get(id);
  }

  @PostMapping("/post-close-exceptions/{id}/disposition")
  @PreAuthorize("hasRole('APPROVER')")
  public ResponseEntity<Map<String, Object>> disposeException(
      @PathVariable UUID id,
      @RequestBody DispositionRequest request,
      @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
      Authentication authentication) {
    var result =
        postCloseExceptions.dispose(
            id, request.disposition(), request.comment(), ifMatch, actor(authentication));
    return ResponseEntity.ok()
        .eTag("\"" + result.version() + "\"")
        .body(map(result.id(), "id", result.status(), "status", result.version(), "version"));
  }

  @GetMapping("/breaks")
  public ResponseEntity<?> breaks(
      @RequestParam String fundId,
      @RequestParam LocalDate asOfDate,
      @RequestParam String reconType,
      @RequestParam(required = false) String ageBucket,
      @RequestParam(required = false) String status,
      @RequestParam(required = false) String owner,
      @RequestParam(required = false) String component,
      jakarta.servlet.http.HttpServletRequest request) {
    List<Map<String, Object>> breakRows = breakRows(fundId, asOfDate, reconType, ageBucket, status, owner, component);
    breakRows.forEach(row -> row.remove("usdEffectRaw"));
    if (acceptsCsv(request))
      return report(breakRows, breakColumns(), request);
    return ResponseEntity.ok(map(breakRows, "breaks", carriedItems(fundId, asOfDate, reconType), "carriedItems"));
  }

  private List<Map<String, Object>> breakRows(
      String fundId, LocalDate asOfDate, String reconType, String ageBucket, String status,
      String owner, String component) {
    String effectiveRunId = breakTiming.effectiveRunId(fundId, reconType, asOfDate);
    if (effectiveRunId == null) return List.of();
    List<Map<String, Object>> rows =
        jdbc.sql(
                "SELECT"
                    + " b.id,b.run_id,b.break_key,b.reason_code,b.fund_id,b.recon_type,b.as_of_date,"
                    + "b.account_id,b.security_or_ref,e.episode_no,e.first_seen,e.last_seen,e.status,"
                    + "e.resolved_on,c.comment,b.details,b.owner_team,b.component,b.usd_effect,b.usd_effect_status"
                    + " FROM break b LEFT JOIN LATERAL (SELECT ep.* FROM break_episode ep WHERE ep.break_key=b.break_key "
                    + "AND ep.fund_id=b.fund_id AND ep.recon_type=b.recon_type AND ep.first_seen<=:date "
                    + "AND (ep.resolved_on IS NULL OR ep.resolved_on>:date) ORDER BY ep.episode_no DESC LIMIT 1) e ON true"
                    + " LEFT JOIN LATERAL (SELECT cm.comment FROM commentary cm WHERE cm.break_key=b.break_key "
                    + "AND cm.as_of_date=:date ORDER BY cm.created_at DESC LIMIT 1) c ON true"
                    + " WHERE b.run_id=:run AND b.fund_id=:fund AND b.as_of_date=:date AND b.recon_type=:type ORDER BY b.break_key")
            .param("fund", fundId)
            .param("date", asOfDate)
            .param("type", reconType)
            .param("run", effectiveRunId)
            .query(
                (rs, n) -> {
                  Long age =
                      rs.getDate("first_seen") == null
                          ? null
                          : calendar.businessDaysBetween(
                              rs.getDate("first_seen").toLocalDate(), asOfDate);
                  Map<String, Object> row =
                      map(
                          rs.getObject("id", UUID.class),
                          "id",
                          rs.getString("run_id"),
                          "runId",
                          rs.getString("break_key"),
                          "breakKey",
                          rs.getString("reason_code"),
                          "reasonCode",
                          rs.getString("fund_id"),
                          "fundId",
                          rs.getString("recon_type"),
                          "reconType",
                          rs.getDate("as_of_date").toLocalDate(),
                          "asOfDate",
                          rs.getString("account_id"),
                          "accountId",
                          rs.getString("security_or_ref"),
                          "securityOrRef",
                          rs.getObject("episode_no"),
                          "episodeNo",
                          rs.getObject("first_seen"),
                          "firstSeen",
                          rs.getObject("last_seen"),
                          "lastSeen",
                          rs.getObject("episode_no") == null ? null : "OPEN",
                          "status",
                          rs.getObject("resolved_on"),
                          "resolvedOn",
                          age,
                          "ageBusinessDays",
                          age == null ? null : ageBucket(age),
                          "ageBucket",
                          rs.getString("comment"),
                          "commentary",
                          details(rs.getString("details"), rs.getString("recon_type"), rs.getString("reason_code")),
                          "details",
                          rs.getString("owner_team"), "owner",
                          rs.getString("component"), "component",
                          roundMoney(rs.getBigDecimal("usd_effect")), "usdEffect",
                          rs.getBigDecimal("usd_effect"), "usdEffectRaw",
                          rs.getString("usd_effect_status"), "usdEffectStatus",
                          false,
                          "overdueTiming");
                  return row;
                })
            .list();
    Map<String, Boolean> overdue = breakTiming.overdueTiming(fundId, reconType, asOfDate,
        rows.stream().map(row -> row.get("breakKey").toString()).distinct().toList());
    rows.forEach(row -> row.put("overdueTiming", overdue.getOrDefault(row.get("breakKey").toString(), false)));
    return rows.stream()
        .filter(row -> ageBucket == null || ageBucket.equals(row.get("ageBucket")))
        .filter(row -> status == null || status.equals(row.get("status")))
        .filter(row -> owner == null || owner.equals(row.get("owner")))
        .filter(row -> component == null || component.equals(row.get("component")))
        .toList();
  }

  private Map<String, Object> details(String raw, String reconType, String reasonCode) {
    try {
      Map<String, Object> value = DETAILS_MAPPER
          .readValue(raw, new com.fasterxml.jackson.core.type.TypeReference<>() { });
      value.putIfAbsent("kind", reconType + "." + reasonCode);
      value.replaceAll((key, item) -> roundDetail(key, item));
      return value;
    } catch (Exception e) {
      return Map.of("kind", reconType + "." + reasonCode);
    }
  }

  private List<Map<String, Object>> carriedItems(
      String fundId, LocalDate asOfDate, String reconType) {
    return jdbc.sql(
            "SELECT"
                + " ci.id,ci.exception_id,ci.from_close_id,ci.from_version,ci.reason,ci.details,ci.created_at,ci.actor"
                + " FROM carried_item ci JOIN close c ON c.id=ci.to_close_id WHERE c.fund_id=:fund"
                + " AND c.recon_type=:type AND c.as_of_date=:date ORDER BY ci.created_at,ci.id")
        .param("fund", fundId)
        .param("type", reconType)
        .param("date", asOfDate)
        .query(
            (rs, n) ->
                map(
                    rs.getObject(1, UUID.class),
                    "id",
                    rs.getObject(2, UUID.class),
                    "exceptionId",
                    rs.getObject(3, UUID.class),
                    "fromCloseId",
                    rs.getInt(4),
                    "fromVersion",
                    "CARRIED",
                    "type",
                    rs.getString(5),
                    "reason",
                    rs.getObject(6),
                    "details",
                    rs.getObject(7),
                    "createdAt",
                    rs.getString(8),
                    "actor",
                    0,
                    "ageBusinessDays",
                    "0-1",
                    "ageBucket"))
        .list();
  }

  @PostMapping("/episodes/{id}/commentary")
  @PreAuthorize("hasAnyRole('PREPARER','REVIEWER')")
  public ResponseEntity<Map<String, Object>> commentary(
      @PathVariable UUID id,
      @RequestBody CommentaryRequest request,
      Authentication authentication) {
    Map<String, Object> episode =
        jdbc.sql(
                "SELECT break_key,fund_id,recon_type,first_seen,last_seen FROM break_episode WHERE"
                    + " id=:id")
            .param("id", id)
            .query(
                (rs, n) ->
                    map(
                        rs.getString(1),
                        "breakKey",
                        rs.getString(2),
                        "fundId",
                        rs.getString(3),
                        "reconType",
                        rs.getDate(4).toLocalDate(),
                        "firstSeen",
                        rs.getDate(5).toLocalDate(),
                        "lastSeen"))
            .optional()
            .orElseThrow(
                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Episode not found"));
    if (request.asOfDate() == null || request.comment() == null || request.comment().isBlank())
      throw new IllegalArgumentException("asOfDate and comment are required");
    jdbc.sql(
            "INSERT INTO commentary(id,break_key,as_of_date,actor,comment) VALUES"
                + " (:id,:key,:date,:actor,:comment)")
        .param("id", UUID.randomUUID())
        .param("key", episode.get("breakKey"))
        .param("date", request.asOfDate())
        .param("actor", authentication.getName())
        .param("comment", request.comment())
        .update();
    Map<String, Object> body =
        map(
            episode.get("breakKey"),
            "breakKey",
            request.asOfDate(),
            "asOfDate",
            authentication.getName(),
            "actor",
            request.comment(),
            "comment");
    return ResponseEntity.status(HttpStatus.CREATED).body(body);
  }

  @GetMapping("/reports/break-ageing")
  public ResponseEntity<?> breakAgeing(
      @RequestParam String fundId,
      @RequestParam LocalDate asOfDate,
      @RequestParam String reconType,
      jakarta.servlet.http.HttpServletRequest request) {
    List<Map<String, Object>> rows =
        new ArrayList<>(breakRows(fundId, asOfDate, reconType, null, null, null, null));
    rows.forEach(row -> row.remove("usdEffectRaw"));
    rows.forEach(row -> row.put("type", "BREAK"));
    for (Map<String, Object> carried : carriedItems(fundId, asOfDate, reconType)) {
      rows.add(
          map(
              carried.get("id"),
              "id",
              fundId,
              "fundId",
              reconType,
              "reconType",
              asOfDate,
              "asOfDate",
              null,
              "breakKey",
              carried.get("reason"),
              "reasonCode",
              "CARRIED",
              "type",
              0,
              "ageBusinessDays",
              "0-1",
              "ageBucket",
              carried.get("fromVersion"),
              "originVersion",
              carried.get("details"),
              "details"));
    }
    return report(
        rows,
        List.of(
            "fundId",
            "reconType",
            "asOfDate",
            "type",
            "breakKey",
            "reasonCode",
            "ageBusinessDays",
            "ageBucket",
            "episodeNo",
            "commentary",
            "owner",
            "component",
            "overdueTiming",
            "usdEffect",
            "usdEffectStatus"),
        request);
  }

  @GetMapping("/reports/ibor-abor-summary")
  public ResponseEntity<?> iborAborSummary(
      @RequestParam LocalDate asOf,
      @RequestParam String fund,
      jakarta.servlet.http.HttpServletRequest request) {
    Map<String, SummaryTotal> totals = new java.util.TreeMap<>();
    for (String type : List.of("R4", "R5"))
      for (Map<String, Object> row : breakRows(fund, asOf, type, null, null, null, null)) {
        String owner = row.get("owner") == null ? "Trade Support" : row.get("owner").toString();
        String reason = row.get("reasonCode").toString();
        String bucket = row.get("ageBucket") == null ? null : row.get("ageBucket").toString();
        String key = type + "|" + owner + "|" + reason + "|" + bucket;
        SummaryTotal total = totals.computeIfAbsent(key, ignored -> new SummaryTotal(type, owner, reason, bucket));
        total.count++;
        if (row.get("usdEffectRaw") instanceof java.math.BigDecimal amount) total.effect = total.effect.add(amount);
        else total.withoutEffect++;
      }
    List<Map<String, Object>> rows = totals.values().stream().map(total -> map(total.reconType, "reconType", total.owner, "owner",
        total.reason, "reasonCode", total.bucket, "ageBucket", total.count, "count",
        roundMoney(total.effect), "usdEffect", total.withoutEffect, "withoutEffect")).toList();
    return report(rows, List.of("reconType", "owner", "reasonCode", "ageBucket", "count", "usdEffect", "withoutEffect"), request);
  }

  private static final class SummaryTotal {
    final String reconType;
    final String owner;
    final String reason;
    final String bucket;
    long count;
    long withoutEffect;
    java.math.BigDecimal effect = java.math.BigDecimal.ZERO;
    SummaryTotal(String reconType, String owner, String reason, String bucket) {
      this.reconType = reconType;
      this.owner = owner;
      this.reason = reason;
      this.bucket = bucket;
    }
  }

  @GetMapping("/reports/close-status")
  public ResponseEntity<?> closeStatus(
      @RequestParam String fundId,
      @RequestParam LocalDate asOfDate,
      @RequestParam String reconType,
      jakarta.servlet.http.HttpServletRequest request) {
    List<Map<String, Object>> rows = closes(fundId, asOfDate, reconType);
    return report(
        rows,
        List.of("id", "fundId", "reconType", "asOfDate", "version", "status", "runId"),
        request);
  }

  @PostMapping("/reference-snapshots/reload")
  @PreAuthorize("hasAnyRole('PREPARER','APPROVER')")
  public Map<String, String> reloadReferences() {
    return snapshots.reload();
  }

  private ResponseEntity<?> report(
      List<Map<String, Object>> rows,
      List<String> columns,
      jakarta.servlet.http.HttpServletRequest request) {
    if (request.getHeader(HttpHeaders.ACCEPT) != null
        && request.getHeader(HttpHeaders.ACCEPT).contains("text/csv")) {
      StringBuilder csv = new StringBuilder();
      csv.append(String.join(",", columns)).append("\r\n");
      for (Map<String, Object> row : rows) {
        for (int i = 0; i < columns.size(); i++) {
          if (i > 0) csv.append(',');
          csv.append(csvCell(csvValue(row, columns.get(i))));
        }
        csv.append("\r\n");
      }
      return ResponseEntity.ok()
          .contentType(MediaType.parseMediaType("text/csv"))
          .body(csv.toString());
    }
    return ResponseEntity.ok(rows);
  }

  private boolean acceptsCsv(jakarta.servlet.http.HttpServletRequest request) {
    return request.getHeader(HttpHeaders.ACCEPT) != null
        && request.getHeader(HttpHeaders.ACCEPT).contains("text/csv");
  }

  private List<String> breakColumns() {
    List<String> columns = new ArrayList<>(List.of("id", "runId", "breakKey", "reasonCode", "fundId",
        "reconType", "asOfDate", "accountId", "securityOrRef", "episodeNo", "firstSeen", "lastSeen",
        "resolvedOn", "status", "ageBusinessDays", "ageBucket", "commentary", "owner", "component",
        "overdueTiming", "usdEffect", "usdEffectStatus"));
    for (String key : List.of("kind", "pass", "explained", "ibor_book_cost_local", "abor_book_cost_local",
        "diff_local", "ccy", "fx_to_usd", "fx_flag", "ibor_method", "abor_method", "cost_basis_shift_local",
        "cost_basis_shift_usd", "book_cost_diff_local", "book_cost_diff_usd", "invalid_inputs", "price_ibor",
        "price_abor", "price_source_ibor", "price_source_abor", "price_time_ibor", "price_time_abor", "fx_ibor",
        "fx_abor", "ai_ibor", "ai_abor", "day_count_ibor", "day_count_abor", "day_count_tag", "ai_ibor_recomputed",
        "qty_ibor", "qty_abor", "post_cutoff_qty")) columns.add("d_" + key);
    return columns;
  }

  private Object csvValue(Map<String, Object> row, String column) {
    if (!column.startsWith("d_")) return row.get(column);
    Object value = ((Map<?, ?>) row.get("details")).get(column.substring(2));
    if (column.equals("d_invalid_inputs") && value instanceof List<?> items) {
      return items.stream().map(item -> {
        Map<?, ?> input = (Map<?, ?>) item;
        return input.get("book") + "." + input.get("field") + "=" + input.get("value");
      }).collect(java.util.stream.Collectors.joining(";"));
    }
    return value;
  }

  private Object roundDetail(String key, Object value) {
    if (value instanceof java.math.BigDecimal decimal
        && (key.endsWith("_usd") || key.endsWith("_local") || key.startsWith("ai_")))
      return roundMoney(decimal);
    return value;
  }

  private java.math.BigDecimal roundMoney(java.math.BigDecimal value) {
    return value == null ? null : value.setScale(2, java.math.RoundingMode.HALF_EVEN);
  }

  private String csvCell(Object value) {
    String text = value == null ? "" : value instanceof java.math.BigDecimal decimal
        ? decimal.toPlainString() : value.toString();
    return "\"" + text.replace("\"", "\"\"") + "\"";
  }

  private String ageBucket(long days) {
    if (days <= 1) return "0-1";
    if (days <= 5) return "2-5";
    if (days <= 10) return "6-10";
    if (days <= 30) return "11-30";
    return ">30";
  }

  private Map<String, Object> runMap(java.sql.ResultSet rs, int n) throws java.sql.SQLException {
    return map(
        rs.getString("id"),
        "id",
        rs.getString("fund_id"),
        "fundId",
        rs.getString("recon_type"),
        "reconType",
        rs.getDate("as_of_date").toLocalDate(),
        "asOfDate",
        rs.getString("status"),
        "status",
        rs.getString("xref_snapshot_id"),
        "xrefSnapshotId",
        rs.getString("fx_snapshot_id"),
        "fxSnapshotId",
        rs.getString("calendar_snapshot_id"),
        "calendarSnapshotId",
        rs.getString("expected_sources_snapshot_id"),
        "expectedSourcesSnapshotId",
        rs.getString("match_rules_snapshot_id"),
        "matchRulesSnapshotId",
        rs.getString("matcher_build_id"),
        "matcherBuildId",
        rs.getString("git_commit"),
        "gitCommit",
        rs.getString("input_digest"),
        "inputDigest",
        rs.getObject("trigger_id", UUID.class),
        "triggerId");
  }

  private static Map<String, Object> map(Object... pairs) {
    Map<String, Object> result = new LinkedHashMap<>();
    for (int i = 0; i < pairs.length; i += 2) result.put((String) pairs[i + 1], pairs[i]);
    return result;
  }

  public record CreateRunRequest(String fundId, String reconType, LocalDate asOfDate) {}

  public record CommentaryRequest(String comment, LocalDate asOfDate) {}

  public record TransitionRequest(Integer versionNo, String action, String comment) {}

  public record ReopenRequest(String reason) {}

  public record DispositionRequest(String disposition, String comment) {}

  private Actor actor(Authentication authentication) {
    String role =
        authentication.getAuthorities().stream()
            .map(org.springframework.security.core.GrantedAuthority::getAuthority)
            .filter(value -> value.startsWith("ROLE_"))
            .map(value -> value.substring("ROLE_".length()))
            .findFirst()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.FORBIDDEN));
    return new Actor(authentication.getName(), Role.valueOf(role));
  }
}
