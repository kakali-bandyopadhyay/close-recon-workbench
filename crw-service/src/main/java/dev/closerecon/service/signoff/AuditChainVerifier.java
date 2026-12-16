package dev.closerecon.service.signoff;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class AuditChainVerifier {
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    public AuditChainVerifier(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public Map<String, Object> verify(UUID closeId) {
        var rows = jdbc.sql("SELECT id,version_no,from_state,to_state,actor,role,occurred_at,comment,prev_hash,hash "
                        + "FROM audit_event WHERE close_id=:close ORDER BY id")
                .param("close", closeId)
                .query((rs, row) -> new AuditRow(rs.getLong(1), (Integer) rs.getObject(2), rs.getString(3),
                        rs.getString(4), rs.getString(5), rs.getString(6), rs.getTimestamp(7).toInstant(),
                        rs.getString(8), rs.getString(9), rs.getString(10)))
                .list();
        String previous = null;
        Long brokenId = null;
        for (AuditRow row : rows) {
            ObjectNode event = json.createObjectNode();
            event.put("closeId", closeId.toString());
            if (row.versionNo == null) event.putNull("versionNo");
            else event.put("versionNo", row.versionNo);
            putNullable(event, "from", row.fromState);
            event.put("to", row.toState);
            event.put("actor", row.actor);
            event.put("role", row.role);
            event.put("occurredAt", row.occurredAt.truncatedTo(ChronoUnit.MICROS).toString());
            putNullable(event, "comment", row.comment);
            String expectedHash = ContentHash.sha256((previous == null ? "" : previous)
                    + CanonicalJson.canonicalize(event));
            if (!java.util.Objects.equals(previous, row.previousHash)
                    || !java.util.Objects.equals(expectedHash, row.hash)) {
                brokenId = row.id;
                break;
            }
            previous = row.hash;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("valid", brokenId == null);
        result.put("events", rows.size());
        result.put("firstBrokenId", brokenId);
        return result;
    }

    private void putNullable(ObjectNode node, String name, String value) {
        if (value == null) node.putNull(name);
        else node.put(name, value);
    }

    private record AuditRow(long id, Integer versionNo, String fromState, String toState, String actor,
                            String role, Instant occurredAt, String comment, String previousHash, String hash) {
    }
}
