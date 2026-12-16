package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.match.MatchContext;
import dev.closerecon.core.match.MatchRules;
import dev.closerecon.core.match.SecurityXref;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class RunReferenceDataLoader {
    private final JdbcClient jdbc;
    private final ObjectMapper json;
    private final ObjectMapper yaml = new ObjectMapper(new YAMLFactory());

    public RunReferenceDataLoader(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public LoadedReferences load(String runId) {
        Map<String, JsonNode> contents = jdbc.sql("SELECT rs.kind,rs.canonical_content "
                        + "FROM recon_run r JOIN reference_snapshot rs ON rs.id IN "
                        + "(r.xref_snapshot_id,r.fx_snapshot_id,r.calendar_snapshot_id,r.match_rules_snapshot_id) "
                        + "WHERE r.id=:run")
                .param("run", runId)
                .query((rs, row) -> Map.entry(rs.getString(1), read(rs.getString(2))))
                .list().stream().collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        try {
            MatchRules rules = MatchRules.fromYaml(asYaml(contents.get("MATCH_RULES")));
            SecurityXref xref = SecurityXref.fromCsv(asCsv(contents.get("SECURITY_XREF")));
            BusinessCalendar calendar = BusinessCalendar.fromYaml(asYaml(contents.get("CALENDAR")));
            return new LoadedReferences(new MatchContext(rules, xref, calendar), fxRates(contents.get("FX")));
        } catch (Exception e) {
            throw new IllegalStateException("Could not load the immutable references for run " + runId, e);
        }
    }

    private JsonNode read(String content) {
        try {
            return json.readTree(content);
        } catch (Exception e) {
            throw new IllegalStateException("Invalid reference snapshot JSON", e);
        }
    }

    private ByteArrayInputStream asYaml(JsonNode node) throws Exception {
        return new ByteArrayInputStream(yaml.writeValueAsBytes(node));
    }

    private ByteArrayInputStream asCsv(JsonNode node) {
        StringBuilder csv = new StringBuilder("source_id,external_security_id,security_id\n");
        for (JsonNode row : node.path("security_xref")) {
            csv.append(row.path("source_id").asText()).append(',')
                    .append(row.path("external_security_id").asText()).append(',')
                    .append(row.path("security_id").asText()).append('\n');
        }
        return new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8));
    }

    private Map<FxKey, BigDecimal> fxRates(JsonNode node) {
        Map<FxKey, BigDecimal> rates = new HashMap<>();
        for (JsonNode row : node.path("fx_rates")) {
            LocalDate date = LocalDate.parse(row.path("rate_date").asText());
            String currency = row.path("from_ccy").asText().trim();
            if ("USD".equals(currency) && "USD".equals(row.path("to_ccy").asText().trim())) {
                rates.put(new FxKey(date, currency), BigDecimal.ONE);
            } else if ("USD".equals(row.path("to_ccy").asText().trim())) {
                rates.put(new FxKey(date, currency), new BigDecimal(row.path("rate").asText()));
            }
        }
        return Map.copyOf(rates);
    }

    public record LoadedReferences(MatchContext matchContext, Map<FxKey, BigDecimal> fxRates) {
        public BigDecimal fxRate(LocalDate date, String currency) {
            if (currency == null) return null;
            String normalized = currency.trim();
            if ("USD".equals(normalized)) return BigDecimal.ONE;
            return fxRates.get(new FxKey(date, normalized));
        }
    }

    public record FxKey(LocalDate date, String currency) {
    }
}
