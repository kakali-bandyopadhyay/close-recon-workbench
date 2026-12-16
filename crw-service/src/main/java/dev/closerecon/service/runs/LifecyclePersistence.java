package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.signoff.CloseVersion;
import dev.closerecon.core.signoff.Outcome;
import dev.closerecon.core.signoff.Supersession;
import dev.closerecon.core.signoff.TransitionEvent;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class LifecyclePersistence {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final Clock clock;

    public LifecyclePersistence(JdbcClient jdbc, ObjectMapper json, Clock clock) {
        this.jdbc = jdbc;
        this.json = json;
        this.clock = clock;
    }

    public void persistOutcome(UUID closeId, Outcome outcome, String eventKey) {
        Map<Integer, VersionRow> existing = jdbc.sql("SELECT version_no,run_id,status,preparer,reviewer,approver,version,reopen,reopen_reason "
                        + "FROM close_version WHERE close_id=:close ORDER BY version_no")
                .param("close", closeId)
                .query((rs, row) -> new VersionRow(rs.getInt(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getString(5), rs.getString(6), rs.getLong(7), rs.getBoolean(8), rs.getString(9)))
                .list().stream().collect(java.util.stream.Collectors.toMap(row -> row.versionNo, row -> row));
        for (CloseVersion version : outcome.close().versions()) {
            VersionRow old = existing.get(version.versionNo());
            if (old == null) insertVersion(closeId, version);
            else if (!same(old, version)) updateVersion(closeId, version, old.version);
        }
        Set<String> persistedSupersessions = new HashSet<>(jdbc.sql("SELECT from_version||':'||to_version "
                        + "FROM close_version_supersession WHERE close_id=:close")
                .param("close", closeId).query(String.class).list());
        for (Supersession supersession : outcome.close().supersessions()) {
            String key = supersession.fromVersion() + ":" + supersession.toVersion();
            if (persistedSupersessions.add(key)) insertSupersession(closeId, supersession);
        }
        for (TransitionEvent event : outcome.events()) {
            writeAudit(closeId, event);
            writeEvent("CloseTransitioned", closeId.toString(), eventKey,
                    Map.of("versionNo", event.versionNo(), "from", event.from() == null ? "" : event.from().name(),
                            "to", event.to().name(), "actor", event.actor(), "role", event.role().name()));
        }
        outcome.supersession().ifPresent(supersession -> writeEvent("CloseSuperseded", closeId.toString(), eventKey,
                Map.of("fromVersion", supersession.fromVersion(), "toVersion", supersession.toVersion(),
                        "reason", supersession.reason(), "actor", supersession.actor())));
    }

    public void writeRunCreated(String runId, String fund, String reconType, java.time.LocalDate date, String status) {
        writeEvent("RunCreated", runId, eventKey(fund, reconType, date),
                Map.of("runId", runId, "fundId", fund, "reconType", reconType,
                        "asOfDate", date.toString(), "status", status));
    }

    public static String eventKey(String fund, String reconType, java.time.LocalDate date) {
        return fund + "|" + reconType + "|" + date;
    }

    private void insertVersion(UUID closeId, CloseVersion version) {
        jdbc.sql("INSERT INTO close_version(id,close_id,version_no,run_id,status,preparer,reviewer,approver,reopen,reopen_reason) "
                        + "VALUES (:id,:close,:number,:run,:status,:preparer,:reviewer,:approver,:reopen,:reason)")
                .param("id", UUID.randomUUID())
                .param("close", closeId)
                .param("number", version.versionNo())
                .param("run", version.runId())
                .param("status", version.state().name())
                .param("preparer", version.preparer())
                .param("reviewer", version.reviewer())
                .param("approver", version.approver())
                .param("reopen", version.reopen())
                .param("reason", version.reopenReason())
                .update();
    }

    private void updateVersion(UUID closeId, CloseVersion version, long expectedVersion) {
        int updated = jdbc.sql("UPDATE close_version SET status=:status,preparer=:preparer,reviewer=:reviewer,"
                        + "approver=:approver,reopen=:reopen,reopen_reason=:reason,version=version+1 "
                        + "WHERE close_id=:close AND version_no=:number AND version=:version")
                .param("status", version.state().name())
                .param("preparer", version.preparer())
                .param("reviewer", version.reviewer())
                .param("approver", version.approver())
                .param("reopen", version.reopen())
                .param("reason", version.reopenReason())
                .param("close", closeId)
                .param("number", version.versionNo())
                .param("version", expectedVersion)
                .update();
        if (updated != 1) throw new IllegalStateException("Close version changed concurrently");
    }

    private void insertSupersession(UUID closeId, Supersession supersession) {
        jdbc.sql("INSERT INTO close_version_supersession(close_id,from_version,to_version,reason,actor) "
                        + "VALUES (:close,:from,:to,:reason,:actor)")
                .param("close", closeId)
                .param("from", supersession.fromVersion())
                .param("to", supersession.toVersion())
                .param("reason", supersession.reason())
                .param("actor", supersession.actor())
                .update();
    }

    private boolean same(VersionRow row, CloseVersion version) {
        return row.runId.equals(version.runId()) && row.status.equals(version.state().name())
                && java.util.Objects.equals(row.preparer, version.preparer())
                && java.util.Objects.equals(row.reviewer, version.reviewer())
                && java.util.Objects.equals(row.approver, version.approver())
                && row.reopen == version.reopen()
                && java.util.Objects.equals(row.reopenReason, version.reopenReason());
    }

    private void writeAudit(UUID closeId, TransitionEvent event) {
        writeAuditRecord(closeId, event.versionNo(), event.from() == null ? null : event.from().name(),
                event.to().name(), event.actor(), event.role().name(), event.comment());
    }

    public void writeAuditRecord(UUID closeId, Integer versionNo, String from, String to,
                                 String actor, String role, String comment) {
        Instant occurredAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
        String previousHash = jdbc.sql("SELECT hash FROM audit_event WHERE close_id=:close ORDER BY id DESC LIMIT 1")
                .param("close", closeId).query(String.class).optional().orElse(null);
        ObjectNode canonicalEvent = json.createObjectNode();
        canonicalEvent.put("closeId", closeId.toString());
        if (versionNo == null) canonicalEvent.putNull("versionNo");
        else canonicalEvent.put("versionNo", versionNo);
        putNullable(canonicalEvent, "from", from);
        canonicalEvent.put("to", to);
        canonicalEvent.put("actor", actor);
        canonicalEvent.put("role", role);
        canonicalEvent.put("occurredAt", occurredAt.toString());
        putNullable(canonicalEvent, "comment", comment);
        String canonical = CanonicalJson.canonicalize(canonicalEvent);
        String hash = ContentHash.sha256((previousHash == null ? "" : previousHash) + canonical);
        jdbc.sql("INSERT INTO audit_event(close_id,version_no,from_state,to_state,actor,role,occurred_at,comment,prev_hash,hash) "
                        + "VALUES (:close,:number,:from,:to,:actor,:role,:time,:comment,:previous,:hash)")
                .param("close", closeId)
                .param("number", versionNo)
                .param("from", from)
                .param("to", to)
                .param("actor", actor)
                .param("role", role)
                .param("time", occurredAt.atOffset(java.time.ZoneOffset.UTC))
                .param("comment", comment)
                .param("previous", previousHash)
                .param("hash", hash)
                .update();
    }

    private void writeEvent(String eventType, String aggregateId, String eventKey, Map<String, Object> fields) {
        UUID eventId = UUID.randomUUID();
        Instant occurredAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
        Map<String, Object> payload = new HashMap<>();
        payload.put("schema_version", 1);
        payload.put("event_id", eventId.toString());
        payload.put("event_type", eventType);
        payload.put("occurred_at", occurredAt.toString());
        payload.putAll(fields);
        jdbc.sql("INSERT INTO outbox(id,aggregate_type,aggregate_id,event_type,payload,event_key) "
                        + "VALUES (:id,'CLOSE',:aggregate,:type,CAST(:payload AS jsonb),:key)")
                .param("id", eventId)
                .param("aggregate", aggregateId)
                .param("type", eventType)
                .param("payload", writeJson(payload))
                .param("key", eventKey)
                .update();
    }

    public void writeExceptionEvent(String eventType, String exceptionId, String eventKey,
                                    Map<String, Object> fields) {
        writeEvent(eventType, exceptionId, eventKey, fields);
    }

    private void putNullable(ObjectNode node, String name, String value) {
        if (value == null) node.putNull(name);
        else node.put(name, value);
    }

    private String writeJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Could not encode lifecycle event", e);
        }
    }

    private record VersionRow(int versionNo, String runId, String status, String preparer, String reviewer,
                              String approver, long version, boolean reopen, String reopenReason) {
    }
}
