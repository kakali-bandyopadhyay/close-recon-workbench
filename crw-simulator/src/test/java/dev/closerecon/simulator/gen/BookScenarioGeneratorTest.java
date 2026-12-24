package dev.closerecon.simulator.gen;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.hash.ContentHash;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BookScenarioGeneratorTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final BookScenarioGenerator generator = new BookScenarioGenerator(Path.of("..", "config"));

  @Test
  void sameSeedGivesTheSameFilesAndAnotherSeedOnlyOtherCleanPositions(@TempDir Path directory) throws Exception {
    Scenario first = generator.generate(42);
    first.writeTo(directory.resolve("a"));
    generator.generate(42).writeTo(directory.resolve("b"));
    try (var files = Files.list(directory.resolve("a"))) {
      for (Path file : files.toList())
        assertThat(Files.mismatch(file, directory.resolve("b").resolve(file.getFileName()))).isEqualTo(-1);
    }
    assertThat(directory.resolve("a").resolve("ground_truth_checks.csv")).exists();

    Scenario other = generator.generate(7);
    assertThat(payloads(other, false)).isEqualTo(payloads(first, false));
    assertThat(payloads(other, true)).isNotEqualTo(payloads(first, true));
  }

  @Test
  void everyFundHasItsPositionsAndEveryManifestDescribesItsRecords() {
    Scenario scenario = generator.generate(42);
    Map<String, List<JsonNode>> batches = new HashMap<>();
    List<String> all = new ArrayList<>(scenario.records());
    all.addAll(scenario.late());
    for (String raw : all) {
      JsonNode message = read(raw);
      batches.computeIfAbsent(message.path("batch_id").asText(), k -> new ArrayList<>()).add(message);
    }
    assertThat(cleanAccounts(all, "EQUITY_LS")).isEqualTo(57);
    assertThat(cleanAccounts(all, "CREDIT")).isEqualTo(52);
    assertThat(cleanAccounts(all, "GLOBAL_MACRO")).isEqualTo(53);

    List<String> manifests = new ArrayList<>(scenario.manifests());
    manifests.addAll(scenario.lateManifests());
    assertThat(manifests).hasSize(3 * 4 * 4 + 1);
    for (String raw : manifests) {
      JsonNode manifest = read(raw);
      List<JsonNode> records = batches.remove(manifest.path("batch_id").asText());
      assertThat(records).hasSize(manifest.path("record_count").asInt());
      assertThat(manifest.path("content_hash").asText()).isEqualTo(ContentHash.batch(records.stream()
          .map(r -> new ContentHash.MessageDigestRow(r.path("message_id").asText(),
              ContentHash.payload(r.path("payload").toString()))).toList()));
    }
    assertThat(batches).isEmpty();
  }

  @Test
  void truthCoversEveryBookReasonAndTheSalesCloseLots() {
    Scenario scenario = generator.generate(42);
    Map<String, Long> reasons = Csv.rows(scenario.groundTruth()).stream()
        .filter(row -> "BASE".equals(row.get("stage")))
        .collect(Collectors.groupingBy(row -> row.get("reason_code"), Collectors.counting()));
    for (String reason : List.of("TIMING_EXPLAINED", "FX_RATE_DIFF", "ACCRUAL_DIFF", "VALUATION_INPUT_INVALID",
        "BOOK_COST_DIFF", "LOT_COST_DIFF", "LOT_RELIEF_METHOD_MISMATCH"))
      assertThat(reasons.get(reason)).as(reason).isGreaterThanOrEqualTo(2);
    assertThat(payloads(scenario, true)).anyMatch(p -> p.contains("CLOSED_TODAY"));
    assertThat(Csv.rows(scenario.groundTruthEpisodes()))
        .filteredOn(row -> "Y".equals(row.get("overdue_timing"))).singleElement()
        .satisfies(row -> assertThat(row).containsEntry("first_seen", "2026-12-24")
            .containsEntry("age_at_D4", "2"));
  }

  @Test
  void quotedCellsSurviveARoundTrip() {
    List<String> cells = List.of("a", "", "b,c", "say \"yes\"");
    assertThat(Csv.cells(Csv.line(cells))).isEqualTo(cells);
  }

  private static long cleanAccounts(List<String> records, String fund) {
    return records.stream().map(BookScenarioGeneratorTest::read)
        .filter(m -> fund.equals(m.path("fund_id").asText()))
        .map(m -> m.path("payload").path("account_id").asText()).filter(a -> a.startsWith("BK-F"))
        .distinct().count();
  }

  private static List<String> payloads(Scenario scenario, boolean clean) {
    return scenario.records().stream().map(BookScenarioGeneratorTest::read).map(m -> m.path("payload"))
        .filter(p -> clean == p.path("account_id").asText().startsWith("BK-F"))
        .map(JsonNode::toString).sorted().toList();
  }

  private static JsonNode read(String raw) {
    try {
      return JSON.readTree(raw);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
