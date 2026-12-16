package dev.closerecon.service.signoff;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.Actor;
import dev.closerecon.core.signoff.Close;
import dev.closerecon.core.signoff.CloseKey;
import dev.closerecon.core.signoff.CloseState;
import dev.closerecon.core.signoff.Disposition;
import dev.closerecon.core.signoff.ExceptionAssignment;
import dev.closerecon.core.signoff.ExceptionStatus;
import dev.closerecon.core.signoff.PostCloseException;
import dev.closerecon.core.signoff.Role;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import dev.closerecon.service.runs.CloseLifecycleService;
import dev.closerecon.service.runs.LifecyclePersistence;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PostCloseExceptionService {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ExpectedSources expected;
    private final BusinessCalendar calendar;
    private final CloseLifecycleService closes;
    private final LifecyclePersistence persistence;
    private final CloseTransitionService transitions;

    public PostCloseExceptionService(JdbcClient jdbc, ObjectMapper json, ExpectedSources expected,
                                     BusinessCalendar calendar, CloseLifecycleService closes,
                                     LifecyclePersistence persistence,
                                     @Lazy @Autowired CloseTransitionService transitions) {
        this.jdbc = jdbc;
        this.json = json;
        this.expected = expected;
        this.calendar = calendar;
        this.closes = closes;
        this.persistence = persistence;
        this.transitions = transitions;
    }

    public void recordLate(String fund, String source, LocalDate date, UUID batchId, UUID messageId,
                           boolean manifestMismatch) {
        var fundSources = expected.fund(fund);
        if (fundSources == null) return;
        for (var recon : fundSources.reconTypes().entrySet()) {
            if (!recon.getValue().contains(source)) continue;
            LockedClose origin = lockedClose(fund, recon.getKey(), date).orElse(null);
            if (origin == null) continue;
            String kind = manifestMismatch ? "MANIFEST_MISMATCH_LATE" : "LATE_DATA";
            ExceptionSnapshot existing = findOpen(origin.id, kind).orElse(null);
            if (manifestMismatch && existing == null) {
                ExceptionSnapshot late = findOpen(origin.id, "LATE_DATA").orElse(null);
                if (late != null) existing = convertToManifestMismatch(late);
            }
            if (existing == null) createLateException(origin, recon.getKey(), date, batchId, messageId, kind);
            else appendLateData(existing, batchId, messageId);
        }
    }

    @Transactional
    public DispositionResult dispose(UUID exceptionId, String dispositionName, String comment,
                                     String ifMatch, Actor actor) {
        Disposition disposition = Disposition.valueOf(dispositionName);
        ExceptionSnapshot initial = snapshot(exceptionId, false);
        lockInDateOrder(initial.origin.asOfDate(), initial.assigned.asOfDate(), initial.origin.fundId());
        closes.load(initial.originId, true);
        closes.load(initial.assignedId, true);
        ExceptionSnapshot current = snapshot(exceptionId, true);
        if (ifMatch == null || ifMatch.isBlank()) throw new CloseTransitionService.MissingIfMatchException();
        if (parseEtag(ifMatch) != current.version) throw new CloseTransitionService.EtagMismatchException();
        PostCloseException domain = current.domain();
        if (disposition == Disposition.REOPEN) {
            String originEtag = jdbc.sql("SELECT version FROM close_version WHERE close_id=:close AND version_no=:number")
                    .param("close", current.originId)
                    .param("number", closes.load(current.originId, false).latest().versionNo())
                    .query(Long.class)
                    .single().toString();
            CloseTransitionService.TransitionResult result = transitions.reopenUnderExistingLocks(
                    current.originId, comment, originEtag, actor);
            ExceptionSnapshot reopened = snapshot(exceptionId, false);
            return new DispositionResult(exceptionId, reopened.status.name(), reopened.version);
        }
        PostCloseException updated = domain.dispose(disposition, actor, null);
        OffsetDateTime disposedAt = OffsetDateTime.now(ZoneOffset.UTC);
        int changed = jdbc.sql("UPDATE post_close_exception SET status=:status,reopen_version=:reopen,disposition=:disposition,"
                        + "disposed_by=:actor,disposed_at=:at,version=version+1 WHERE id=:id AND version=:version")
                .param("status", updated.status().name())
                .param("reopen", updated.reopenVersion())
                .param("disposition", disposition.name())
                .param("actor", actor.userId())
                .param("at", disposedAt)
                .param("id", exceptionId)
                .param("version", current.version)
                .update();
        if (changed != 1) throw new CloseTransitionService.EtagMismatchException();
        if (disposition == Disposition.ACCEPT_NEXT_DAY) insertCarriedItem(current, actor.userId(), comment);
        String state = updated.status().name();
        persistence.writeAuditRecord(current.assignedId, null, current.status.name(), state,
                actor.userId(), actor.role().name(), comment);
        persistence.writeExceptionEvent("PostCloseExceptionDisposed", exceptionId.toString(),
                LifecyclePersistence.eventKey(current.assigned.fundId(), current.assigned.type().name(),
                        current.assigned.asOfDate()), Map.of("exceptionId", exceptionId.toString(),
                        "disposition", disposition.name(), "status", state, "actor", actor.userId()));
        return new DispositionResult(exceptionId, updated.status().name(), current.version + 1);
    }

    public List<Map<String, Object>> list(UUID closeId, String status) {
        StringBuilder sql = new StringBuilder("SELECT id,origin_close_id,close_id,kind,status,version_no,reopen_version,"
                + "batch_ids,details,version,disposition,disposed_by,disposed_at FROM post_close_exception WHERE true");
        if (closeId != null) sql.append(" AND close_id=:close");
        if (status != null) sql.append(" AND status=:status");
        sql.append(" ORDER BY created_at,id");
        var query = jdbc.sql(sql.toString());
        if (closeId != null) query.param("close", closeId);
        if (status != null) query.param("status", status);
        return query.query((rs, row) -> {
            Map<String, Object> value = new HashMap<>();
            value.put("id", rs.getObject(1, UUID.class));
            value.put("originCloseId", rs.getObject(2, UUID.class));
            value.put("closeId", rs.getObject(3, UUID.class));
            value.put("kind", rs.getString(4));
            value.put("status", rs.getString(5));
            value.put("originVersion", rs.getObject(6));
            value.put("reopenVersion", rs.getObject(7));
            value.put("batchIds", rs.getObject(8));
            value.put("details", rs.getObject(9));
            value.put("version", rs.getLong(10));
            value.put("disposition", rs.getString(11));
            value.put("disposedBy", rs.getString(12));
            value.put("disposedAt", rs.getObject(13));
            return value;
        }).list();
    }

    public Map<String, Object> get(UUID exceptionId) {
        return list(null, null).stream()
                .filter(row -> exceptionId.equals(row.get("id")))
                .findFirst()
                .orElseThrow(() -> new java.util.NoSuchElementException("Post-close exception not found"));
    }

    public void onReopenLocked(UUID originCloseId, int reopenVersion) {
        List<ExceptionSnapshot> pending = snapshotsForOrigin(originCloseId, "REOPEN_PENDING", reopenVersion);
        for (ExceptionSnapshot current : pending) {
            PostCloseException updated = current.domain().onReopenLocked();
            updateStatus(current, updated, null, null);
            auditException(current, updated.status().name(), "reopen locked");
        }
    }

    public void markReopenPending(UUID originCloseId, int reopenVersion, Actor actor, String comment) {
        List<UUID> ids = jdbc.sql("SELECT id FROM post_close_exception WHERE origin_close_id=:origin "
                        + "AND status='OPEN' ORDER BY id")
                .param("origin", originCloseId).query(UUID.class).list();
        for (UUID id : ids) {
            ExceptionSnapshot current = snapshot(id, true);
            PostCloseException updated = current.domain().dispose(Disposition.REOPEN, actor, reopenVersion);
            int changed = jdbc.sql("UPDATE post_close_exception SET status=:status,reopen_version=:reopen,"
                            + "disposition='REOPEN',disposed_by=:actor,disposed_at=:at,version=version+1 "
                            + "WHERE id=:id AND version=:version")
                    .param("status", updated.status().name()).param("reopen", updated.reopenVersion())
                    .param("actor", actor.userId()).param("at", OffsetDateTime.now(ZoneOffset.UTC))
                    .param("id", id).param("version", current.version).update();
            if (changed != 1) throw new CloseTransitionService.EtagMismatchException();
            auditException(current, updated.status().name(), comment);
            persistence.writeExceptionEvent("PostCloseExceptionDisposed", id.toString(),
                    LifecyclePersistence.eventKey(current.assigned.fundId(), current.assigned.type().name(),
                            current.assigned.asOfDate()), Map.of("exceptionId", id.toString(),
                            "disposition", "REOPEN", "status", updated.status().name(), "actor", actor.userId()));
        }
    }

    public void onReopenAbandoned(UUID originCloseId, int reopenVersion) {
        List<ExceptionSnapshot> pending = snapshotsForOrigin(originCloseId, "REOPEN_PENDING", reopenVersion);
        for (ExceptionSnapshot current : pending) {
            List<Close> sameFundType = loadCloses(current.origin.fundId(), current.origin.type());
            CloseKey assigned = ExceptionAssignment.assign(current.origin, sameFundType, calendar);
            UUID assignedId = ensureClose(assigned);
            PostCloseException updated = current.domain().onReopenAbandoned(assigned);
            updateStatus(current, updated, assignedId, "ABANDON_REOPEN");
            jdbc.sql("INSERT INTO exception_assignment(exception_id,close_id,reason) VALUES (:exception,:close,'ABANDON_REOPEN')")
                    .param("exception", current.id)
                    .param("close", assignedId)
                    .update();
            ExceptionSnapshot reassigned = current.withAssignment(assignedId, assigned);
            auditException(reassigned, updated.status().name(), "reassigned after abandoned reopen");
            persistence.writeExceptionEvent("ExceptionReassigned", current.id.toString(),
                    LifecyclePersistence.eventKey(assigned.fundId(), assigned.type().name(), assigned.asOfDate()),
                    Map.of("exceptionId", current.id.toString(), "closeId", assignedId.toString(),
                            "reason", "ABANDON_REOPEN"));
        }
    }

    private void createLateException(LockedClose origin, String reconType, LocalDate date,
                                    UUID batchId, UUID messageId, String kind) {
        CloseKey originKey = new CloseKey(origin.fund, ReconType.valueOf(reconType), date);
        List<Close> existingCloses = loadCloses(origin.fund, originKey.type());
        CloseKey assigned = ExceptionAssignment.assign(originKey, existingCloses, calendar);
        UUID assignedId = ensureClose(assigned);
        UUID exceptionId = UUID.randomUUID();
        List<String> batchIds = List.of(batchId.toString());
        Map<String, Object> details = new HashMap<>();
        details.put("batchIds", batchIds);
        details.put("messageIds", List.of(messageId.toString()));
        details.put("recordCount", 1);
        details.put("reason", kind);
        jdbc.sql("INSERT INTO post_close_exception(id,close_id,origin_close_id,kind,status,version_no,batch_ids,details) "
                        + "VALUES (:id,:assigned,:origin,:kind,'OPEN',:version,CAST(:batches AS jsonb),CAST(:details AS jsonb))")
                .param("id", exceptionId)
                .param("assigned", assignedId)
                .param("origin", origin.id)
                .param("kind", kind)
                .param("version", origin.version)
                .param("batches", writeJson(batchIds))
                .param("details", writeJson(details))
                .update();
        jdbc.sql("INSERT INTO exception_assignment(exception_id,close_id,reason) VALUES (:exception,:close,:reason)")
                .param("exception", exceptionId)
                .param("close", assignedId)
                .param("reason", kind)
                .update();
        persistence.writeAuditRecord(assignedId, origin.version, null, "OPEN", "SYSTEM", "SYSTEM",
                "post-close exception raised: " + kind);
        persistence.writeExceptionEvent("PostCloseExceptionRaised", exceptionId.toString(),
                LifecyclePersistence.eventKey(assigned.fundId(), assigned.type().name(), assigned.asOfDate()),
                Map.of("exceptionId", exceptionId.toString(), "originCloseId", origin.id.toString(),
                        "originVersion", origin.version, "assignedCloseId", assignedId.toString(),
                        "kind", kind, "status", "OPEN"));
    }

    private void appendLateData(ExceptionSnapshot current, UUID batchId, UUID messageId) {
        Set<String> batchIds = new LinkedHashSet<>(readStrings(current.batchIds));
        Set<String> messageIds = new LinkedHashSet<>(readStrings(current.details.path("messageIds")));
        if (!messageIds.add(messageId.toString())) return;
        batchIds.add(batchId.toString());
        Map<String, Object> details = json.convertValue(current.details, Map.class);
        details.put("batchIds", List.copyOf(batchIds));
        details.put("messageIds", List.copyOf(messageIds));
        details.put("recordCount", current.details.path("recordCount").asInt() + 1);
        jdbc.sql("UPDATE post_close_exception SET batch_ids=CAST(:batches AS jsonb),details=CAST(:details AS jsonb),version=version+1 "
                        + "WHERE id=:id AND version=:version")
                .param("batches", writeJson(List.copyOf(batchIds)))
                .param("details", writeJson(details))
                .param("id", current.id)
                .param("version", current.version)
                .update();
        persistence.writeExceptionEvent("PostCloseExceptionRaised", current.id.toString(),
                LifecyclePersistence.eventKey(current.assigned.fundId(), current.assigned.type().name(),
                        current.assigned.asOfDate()), Map.of("exceptionId", current.id.toString(),
                        "kind", current.kind, "status", current.status.name(), "messageId", messageId.toString()));
    }

    private ExceptionSnapshot convertToManifestMismatch(ExceptionSnapshot current) {
        int changed = jdbc.sql("UPDATE post_close_exception SET kind='MANIFEST_MISMATCH_LATE',version=version+1 "
                        + "WHERE id=:id AND version=:version")
                .param("id", current.id).param("version", current.version).update();
        if (changed != 1) throw new CloseTransitionService.EtagMismatchException();
        persistence.writeAuditRecord(current.assignedId, current.originVersion, current.kind,
                "MANIFEST_MISMATCH_LATE", "SYSTEM", Role.SYSTEM.name(), "late manifest mismatch identified");
        persistence.writeExceptionEvent("PostCloseExceptionRaised", current.id.toString(),
                LifecyclePersistence.eventKey(current.assigned.fundId(), current.assigned.type().name(),
                        current.assigned.asOfDate()), Map.of("exceptionId", current.id.toString(),
                        "kind", "MANIFEST_MISMATCH_LATE", "status", current.status.name()));
        return current.withKind("MANIFEST_MISMATCH_LATE", current.version + 1);
    }

    private Optional<LockedClose> lockedClose(String fund, String type, LocalDate date) {
        return jdbc.sql("SELECT c.id,c.fund_id,c.recon_type,c.as_of_date,v.version_no "
                        + "FROM close c JOIN close_version v ON v.close_id=c.id AND v.status='LOCKED' "
                        + "WHERE c.fund_id=:fund AND c.recon_type=:type AND c.as_of_date=:date "
                        + "AND NOT EXISTS (SELECT 1 FROM close_version_supersession s "
                        + "WHERE s.close_id=c.id AND s.from_version=v.version_no) "
                        + "AND NOT EXISTS (SELECT 1 FROM close_version active WHERE active.close_id=c.id "
                        + "AND active.status IN ('OPEN','PREPARED','REVIEWED','APPROVED')) ORDER BY v.version_no DESC LIMIT 1")
                .param("fund", fund)
                .param("type", type)
                .param("date", date)
                .query((rs, row) -> new LockedClose(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3),
                        rs.getDate(4).toLocalDate(), rs.getInt(5)))
                .optional();
    }

    private Optional<ExceptionSnapshot> findOpen(UUID originCloseId, String kind) {
        return jdbc.sql("SELECT id,origin_close_id,close_id,kind,status,version_no,reopen_version,batch_ids::text,details::text,version "
                        + "FROM post_close_exception WHERE origin_close_id=:origin AND kind=:kind "
                        + "AND status IN ('OPEN','REOPEN_PENDING') ORDER BY created_at,id LIMIT 1")
                .param("origin", originCloseId)
                .param("kind", kind)
                .query(this::mapException)
                .optional();
    }

    private ExceptionSnapshot snapshot(UUID id, boolean forUpdate) {
        return jdbc.sql("SELECT e.id,e.origin_close_id,e.close_id,e.kind,e.status,e.version_no,e.reopen_version,"
                        + "e.batch_ids::text,e.details::text,e.version,o.fund_id,o.recon_type,o.as_of_date,"
                        + "a.fund_id,a.recon_type,a.as_of_date FROM post_close_exception e "
                        + "JOIN close o ON o.id=e.origin_close_id JOIN close a ON a.id=e.close_id WHERE e.id=:id"
                        + (forUpdate ? " FOR UPDATE OF e" : ""))
                .param("id", id)
                .query((rs, row) -> new ExceptionSnapshot(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                        rs.getObject(3, UUID.class), rs.getString(4), ExceptionStatus.valueOf(rs.getString(5)),
                        rs.getInt(6), (Integer) rs.getObject(7), readArray(rs.getString(8)), readObject(rs.getString(9)),
                        rs.getLong(10), new CloseKey(rs.getString(11), ReconType.valueOf(rs.getString(12)),
                        rs.getDate(13).toLocalDate()), new CloseKey(rs.getString(14), ReconType.valueOf(rs.getString(15)),
                        rs.getDate(16).toLocalDate())))
                .optional().orElseThrow(() -> new java.util.NoSuchElementException("Post-close exception not found"));
    }

    private ExceptionSnapshot mapException(java.sql.ResultSet rs, int row) throws java.sql.SQLException {
        UUID id = rs.getObject(1, UUID.class);
        UUID originId = rs.getObject(2, UUID.class);
        UUID assignedId = rs.getObject(3, UUID.class);
        CloseKey origin = closes.load(originId, false).key();
        CloseKey assigned = closes.load(assignedId, false).key();
        return new ExceptionSnapshot(id, originId, assignedId, rs.getString(4), ExceptionStatus.valueOf(rs.getString(5)),
                rs.getInt(6), (Integer) rs.getObject(7), readArray(rs.getString(8)), readObject(rs.getString(9)),
                rs.getLong(10), origin, assigned);
    }

    private List<ExceptionSnapshot> snapshotsForOrigin(UUID originCloseId, String status, int reopenVersion) {
        List<PendingAssignment> pending = jdbc.sql("SELECT e.id,e.close_id,c.as_of_date FROM post_close_exception e "
                        + "JOIN close c ON c.id=e.close_id WHERE e.origin_close_id=:origin "
                        + "AND e.status=:status AND e.reopen_version=:version ORDER BY c.as_of_date,e.id")
                .param("origin", originCloseId)
                .param("status", status)
                .param("version", reopenVersion)
                .query((rs, row) -> new PendingAssignment(rs.getObject(1, UUID.class),
                        rs.getObject(2, UUID.class), rs.getDate(3).toLocalDate()))
                .list();
        pending.stream().map(PendingAssignment::closeId).distinct().forEach(id -> closes.load(id, true));
        return pending.stream().map(row -> snapshot(row.id, true)).toList();
    }

    private void updateStatus(ExceptionSnapshot current, PostCloseException updated, UUID assignedId, String reason) {
        jdbc.sql("UPDATE post_close_exception SET status=:status,reopen_version=:reopen,close_id=COALESCE(:close,close_id),"
                        + "version=version+1 WHERE id=:id AND version=:version")
                .param("status", updated.status().name())
                .param("reopen", updated.reopenVersion())
                .param("close", assignedId)
                .param("id", current.id)
                .param("version", current.version)
                .update();
    }

    private void auditException(ExceptionSnapshot current, String to, String comment) {
        persistence.writeAuditRecord(current.assignedId, null, current.status.name(), to,
                "SYSTEM", Role.SYSTEM.name(), comment);
    }

    private void insertCarriedItem(ExceptionSnapshot current, String actor, String comment) {
        Map<String, Object> details = new HashMap<>();
        details.put("batchIds", readStrings(current.batchIds));
        details.put("messageIds", readStrings(current.details.path("messageIds")));
        details.put("recordCount", current.details.path("recordCount").asInt());
        details.put("comment", comment);
        jdbc.sql("INSERT INTO carried_item(id,exception_id,from_close_id,from_version,to_close_id,reason,details,actor) "
                        + "VALUES (:id,:exception,:from,:version,:to,'LATE_DATA_ACCEPTED',CAST(:details AS jsonb),:actor)")
                .param("id", UUID.randomUUID())
                .param("exception", current.id)
                .param("from", current.originId)
                .param("version", current.originVersion)
                .param("to", current.assignedId)
                .param("details", writeJson(details))
                .param("actor", actor)
                .update();
    }

    private List<Close> loadCloses(String fund, ReconType type) {
        List<UUID> ids = jdbc.sql("SELECT id FROM close WHERE fund_id=:fund AND recon_type=:type ORDER BY as_of_date")
                .param("fund", fund)
                .param("type", type.name())
                .query(UUID.class)
                .list();
        return ids.stream().map(id -> closes.load(id, false)).toList();
    }

    private UUID ensureClose(CloseKey key) {
        jdbc.sql("INSERT INTO close(id,fund_id,recon_type,as_of_date) VALUES (:id,:fund,:type,:date) "
                        + "ON CONFLICT(fund_id,recon_type,as_of_date) DO NOTHING")
                .param("id", UUID.randomUUID())
                .param("fund", key.fundId())
                .param("type", key.type().name())
                .param("date", key.asOfDate())
                .update();
        return jdbc.sql("SELECT id FROM close WHERE fund_id=:fund AND recon_type=:type AND as_of_date=:date")
                .param("fund", key.fundId())
                .param("type", key.type().name())
                .param("date", key.asOfDate())
                .query(UUID.class)
                .single();
    }

    private void lockInDateOrder(LocalDate origin, LocalDate assigned, String fund) {
        List<LocalDate> dates = origin.equals(assigned) ? List.of(origin) :
                origin.isBefore(assigned) ? List.of(origin, assigned) : List.of(assigned, origin);
        for (LocalDate date : dates) {
            jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:scope,0))")
                    .param("scope", fund + "|" + date)
                    .query((rs, row) -> rs.getObject(1))
                    .single();
        }
    }

    private long parseEtag(String value) {
        String token = value.trim();
        if (token.startsWith("W/")) throw new CloseTransitionService.EtagMismatchException();
        if (token.startsWith("\"") && token.endsWith("\"")) token = token.substring(1, token.length() - 1);
        try {
            return Long.parseLong(token);
        } catch (NumberFormatException e) {
            throw new CloseTransitionService.EtagMismatchException();
        }
    }

    private List<String> readArray(String value) {
        JsonNode node = readObject(value);
        List<String> values = new ArrayList<>();
        if (node.isArray()) node.forEach(item -> values.add(item.asText()));
        return List.copyOf(values);
    }

    private List<String> readStrings(List<String> values) {
        return values;
    }

    private List<String> readStrings(JsonNode node) {
        List<String> values = new ArrayList<>();
        if (node != null && node.isArray()) node.forEach(item -> values.add(item.asText()));
        return values;
    }

    private JsonNode readObject(String value) {
        try {
            return json.readTree(value);
        } catch (Exception e) {
            throw new IllegalStateException("Invalid exception JSON", e);
        }
    }

    private String writeJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Could not encode exception JSON", e);
        }
    }

    private record LockedClose(UUID id, String fund, String type, LocalDate date, int version) {
    }

    private record PendingAssignment(UUID id, UUID closeId, LocalDate date) {
    }

    private record ExceptionSnapshot(UUID id, UUID originId, UUID assignedId, String kind, ExceptionStatus status,
                                     int originVersion, Integer reopenVersion, List<String> batchIds,
                                     JsonNode details, long version, CloseKey origin, CloseKey assigned) {
        private PostCloseException domain() {
            return new PostCloseException(id.toString(), origin, originVersion, status, reopenVersion, assigned);
        }

        private ExceptionSnapshot withAssignment(UUID newAssignedId, CloseKey newAssigned) {
            return new ExceptionSnapshot(id, originId, newAssignedId, kind, status, originVersion, reopenVersion,
                    batchIds, details, version, origin, newAssigned);
        }

        private ExceptionSnapshot withKind(String newKind, long newVersion) {
            return new ExceptionSnapshot(id, originId, assignedId, newKind, status, originVersion, reopenVersion,
                    batchIds, details, newVersion, origin, assigned);
        }
    }

    public record DispositionResult(UUID id, String status, long version) {
    }
}
