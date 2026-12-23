package dev.closerecon.service.reference;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import jakarta.annotation.PostConstruct;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class ReferenceSnapshots {
  private static final List<String> KINDS =
      List.of("SECURITY_XREF", "FX", "CALENDAR", "EXPECTED_SOURCES", "MATCH_RULES", "SECURITY_TERMS", "OWNERSHIP");
  private final ResourceLoader resources;
  private final JdbcClient jdbc;
  private final ObjectMapper json;
  private final ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
  private final AtomicReference<Map<String, String>> current = new AtomicReference<>(Map.of());

  public ReferenceSnapshots(ResourceLoader resources, JdbcClient jdbc, ObjectMapper json) {
    this.resources = resources;
    this.jdbc = jdbc;
    this.json = json;
  }

  @PostConstruct
  public void loadAtStartup() {
    reload();
  }

  /** Reloads reference content from the checked-in synthetic CSV and YAML files. */
  public synchronized Map<String, String> reload() {
    try {
      List<Map<String, String>> securities = csv("classpath:config/reference/securities.csv");
      List<Map<String, String>> xrefs = csv("classpath:config/reference/security_xref.csv");
      List<Map<String, String>> rates = csv("classpath:config/reference/fx_rates.csv");
      List<Map<String, String>> terms = csv("classpath:config/reference/security_terms.csv");
      securities.sort(Comparator.comparing(row -> row.get("security_id")));
      xrefs.sort(
          Comparator.comparing(
              row -> row.get("source_id") + "|" + row.get("external_security_id")));
      rates.sort(
          Comparator.comparing(
              row -> row.get("rate_date") + "|" + row.get("from_ccy") + "|" + row.get("to_ccy")));
      terms.sort(Comparator.comparing(row -> row.get("security_id")));

      ObjectNode xrefContent = json.createObjectNode();
      xrefContent.set("securities", arrayOfRows(securities));
      xrefContent.set("security_xref", arrayOfRows(xrefs));
      ObjectNode fxContent = json.createObjectNode();
      fxContent.set("fx_rates", arrayOfRows(rates));
      ObjectNode termsContent = json.createObjectNode();
      termsContent.set("security_terms", arrayOfRows(terms));
      JsonNode calendar = yaml.readTree(resource("classpath:config/holidays.yml").getInputStream());
      JsonNode expected =
          yaml.readTree(resource("classpath:config/expected-sources.yml").getInputStream());
      JsonNode matchRules =
          yaml.readTree(resource("classpath:config/match-rules.yml").getInputStream());
      JsonNode ownership =
          yaml.readTree(resource("classpath:config/ownership.yml").getInputStream());

      Map<String, String> ids = new LinkedHashMap<>();
      ids.put("SECURITY_XREF", insertSnapshot("SECURITY_XREF", xrefContent));
      ids.put("FX", insertSnapshot("FX", fxContent));
      ids.put("CALENDAR", insertSnapshot("CALENDAR", calendar));
      ids.put("EXPECTED_SOURCES", insertSnapshot("EXPECTED_SOURCES", expected));
      ids.put("MATCH_RULES", insertSnapshot("MATCH_RULES", matchRules));
      ids.put("SECURITY_TERMS", insertSnapshot("SECURITY_TERMS", termsContent));
      ids.put("OWNERSHIP", insertSnapshot("OWNERSHIP", ownership));
      writeReferenceTables(securities, xrefs, rates);
      current.set(Map.copyOf(ids));
      return current.get();
    } catch (Exception e) {
      throw new IllegalStateException("Could not load reference snapshots", e);
    }
  }

  public Map<String, String> current() {
    Map<String, String> value = current.get();
    if (value.size() != KINDS.size())
      throw new IllegalStateException("Reference snapshots have not loaded");
    return value;
  }

  public synchronized String publishFxRates(List<FxRate> rates) {
    List<Map<String, String>> rows =
        rates.stream()
            .map(
                rate ->
                    Map.of(
                        "rate_date",
                        rate.date().toString(),
                        "from_ccy",
                        rate.fromCurrency(),
                        "to_ccy",
                        rate.toCurrency(),
                        "rate",
                        rate.rate().toPlainString()))
            .<Map<String, String>>map(row -> new LinkedHashMap<>(row))
            .sorted(
                Comparator.comparing(
                    row ->
                        row.get("rate_date") + "|" + row.get("from_ccy") + "|" + row.get("to_ccy")))
            .toList();
    ObjectNode content = json.createObjectNode();
    content.set("fx_rates", arrayOfRows(rows));
    try {
      String id = insertSnapshot("FX", content);
      for (Map<String, String> row : rows) {
        jdbc.sql(
                "INSERT INTO fx_rate(rate_date,from_ccy,to_ccy,rate) VALUES (:date,:from,:to,:rate)"
                    + " ON CONFLICT(rate_date,from_ccy,to_ccy) DO UPDATE SET rate=EXCLUDED.rate")
            .param("date", java.time.LocalDate.parse(row.get("rate_date")))
            .param("from", row.get("from_ccy"))
            .param("to", row.get("to_ccy"))
            .param("rate", new java.math.BigDecimal(row.get("rate")))
            .update();
      }
      Map<String, String> ids = new LinkedHashMap<>(current());
      ids.put("FX", id);
      current.set(Map.copyOf(ids));
      return id;
    } catch (Exception e) {
      throw new IllegalStateException("Could not publish FX snapshot", e);
    }
  }

  private String insertSnapshot(String kind, JsonNode content) throws Exception {
    String canonical = CanonicalJson.canonicalize(content);
    String id = ContentHash.sha256(kind + "\n" + canonical);
    jdbc.sql(
            "INSERT INTO reference_snapshot(id,kind,canonical_content) VALUES"
                + " (:id,:kind,CAST(:content AS jsonb)) ON CONFLICT(id) DO NOTHING")
        .param("id", id)
        .param("kind", kind)
        .param("content", canonical)
        .update();
    return id;
  }

  private void writeReferenceTables(
      List<Map<String, String>> securities,
      List<Map<String, String>> xrefs,
      List<Map<String, String>> rates) {
    for (Map<String, String> row : securities) {
      jdbc.sql(
              "INSERT INTO security(security_id,asset_type,currency) VALUES (:id,:asset,:ccy) ON"
                  + " CONFLICT(security_id) DO UPDATE SET"
                  + " asset_type=EXCLUDED.asset_type,currency=EXCLUDED.currency")
          .param("id", row.get("security_id"))
          .param("asset", row.get("asset_type"))
          .param("ccy", row.get("currency"))
          .update();
    }
    for (Map<String, String> row : xrefs) {
      jdbc.sql(
              "INSERT INTO security_xref(source_id,external_security_id,security_id) VALUES"
                  + " (:source,:external,:security) ON CONFLICT(source_id,external_security_id) DO"
                  + " UPDATE SET security_id=EXCLUDED.security_id")
          .param("source", row.get("source_id"))
          .param("external", row.get("external_security_id"))
          .param("security", row.get("security_id"))
          .update();
    }
    for (Map<String, String> row : rates) {
      jdbc.sql(
              "INSERT INTO fx_rate(rate_date,from_ccy,to_ccy,rate) VALUES (:date,:from,:to,:rate)"
                  + " ON CONFLICT(rate_date,from_ccy,to_ccy) DO UPDATE SET rate=EXCLUDED.rate")
          .param("date", java.time.LocalDate.parse(row.get("rate_date")))
          .param("from", row.get("from_ccy"))
          .param("to", row.get("to_ccy"))
          .param("rate", new java.math.BigDecimal(row.get("rate")))
          .update();
    }
  }

  private ArrayNode arrayOfRows(List<Map<String, String>> rows) {
    ArrayNode result = json.createArrayNode();
    for (Map<String, String> row : rows) {
      ObjectNode object = json.createObjectNode();
      row.forEach((key, value) -> object.put(key, value));
      result.add(object);
    }
    return result;
  }

  private List<Map<String, String>> csv(String location) throws Exception {
    try (BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(resource(location).getInputStream(), StandardCharsets.UTF_8))) {
      String[] headers = reader.readLine().split(",", -1);
      List<Map<String, String>> rows = new ArrayList<>();
      String line;
      while ((line = reader.readLine()) != null) {
        if (line.isBlank()) continue;
        String[] values = line.split(",", -1);
        if (values.length != headers.length)
          throw new IllegalArgumentException("Bad CSV row in " + location + ": " + line);
        Map<String, String> row = new LinkedHashMap<>();
        for (int i = 0; i < headers.length; i++) row.put(headers[i], values[i]);
        rows.add(row);
      }
      return rows;
    }
  }

  private Resource resource(String location) {
    Resource resource = resources.getResource(location);
    if (!resource.exists()) throw new IllegalArgumentException("Missing resource " + location);
    return resource;
  }

  public record FxRate(
      java.time.LocalDate date,
      String fromCurrency,
      String toCurrency,
      java.math.BigDecimal rate) {}
}
