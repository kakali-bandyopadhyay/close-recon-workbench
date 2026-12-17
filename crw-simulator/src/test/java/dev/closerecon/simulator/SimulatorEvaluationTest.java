package dev.closerecon.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.match.Break;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchContext;
import dev.closerecon.core.match.MatchInput;
import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.MatchResult;
import dev.closerecon.core.match.MatchRules;
import dev.closerecon.core.match.Matcher;
import dev.closerecon.core.match.SecurityXref;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import java.util.Set;

@Tag("eval")
class SimulatorEvaluationTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final List<String> TYPES = List.of("R2B", "R2A", "R1", "R3");

  @Test
  void t6EvaluatesSeedsAgainstIndependentGroundTruth() throws Exception {
    MatchContext context = context();
    Matcher matcher = new Matcher();
    List<String> failures = new ArrayList<>();
    for (long seed : List.of(42L, 7L, 1234L)) {
      Scenario scenario = new SimulatorGenerator(Path.of("..", "config")).generate(seed);
      assertSimulatorFixes(scenario, context);
      Path output = Path.of("..", "runs", "sim", Long.toString(seed)).toAbsolutePath().normalize();
      scenario.writeTo(output);
      SeedEvaluation evaluation = evaluate(scenario, matcher, context);
      Files.writeString(
          output.resolve("eval_report.csv"), evaluation.csv(), StandardCharsets.UTF_8);
      if (!evaluation.passed())
        failures.addAll(
            evaluation.differences().stream()
                .limit(20)
                .map(s -> "seed " + seed + ": " + s)
                .toList());
    }
    assertThat(failures).as("Matcher evaluation differences (up to 20 shown)").isEmpty();
  }

  private void assertSimulatorFixes(Scenario scenario, MatchContext context) throws Exception {
    JsonNode ep4Internal =
        scenario.records().stream()
            .map(this::read)
            .filter(
                row ->
                    row.path("fund_id").asText().equals("EQUITY_LS")
                        && row.path("as_of_date").asText().equals("2026-12-29")
                        && row.path("source_id").asText().equals("INT_TRD")
                        && row.path("payload").path("trade_id").asText().equals("EP4"))
            .findFirst()
            .orElseThrow();
    JsonNode ep4External =
        scenario.records().stream()
            .map(this::read)
            .filter(
                row ->
                    row.path("fund_id").asText().equals("EQUITY_LS")
                        && row.path("as_of_date").asText().equals("2026-12-29")
                        && row.path("source_id").asText().equals("PB_A")
                        && row.path("payload").path("trade_id").asText().equals("EP4"))
            .findFirst()
            .orElseThrow();
    LocalDate ep4IntSettle =
        LocalDate.parse(ep4Internal.path("payload").path("settlement_date").asText());
    LocalDate ep4ExtSettle =
        LocalDate.parse(ep4External.path("payload").path("settlement_date").asText());
    assertThat(context.calendar().businessDaysBetween(ep4IntSettle, ep4ExtSettle))
        .isGreaterThanOrEqualTo(2);
    assertThat(scenario.groundTruth())
        .anySatisfy(
            line -> {
              String[] row = line.split(",", -1);
              if (row.length == 16 && row[15].equals("EP4") && row[2].equals("BASE")) {
                assertThat(row[6]).isEqualTo("SETTLE_DATE_DIFF");
                assertThat(row[13]).isEqualTo("0.00");
              }
            });

    for (int day : List.of(1, 2, 3)) {
      String suffix = "D" + day + "-20";
      List<JsonNode> item20 =
          scenario.records().stream()
              .map(this::read)
              .filter(
                  row ->
                      row.path("fund_id").asText().equals("EQUITY_LS")
                          && row.path("payload")
                              .path("account_id")
                              .asText()
                              .equals("INJ-EQUITY_LS-" + suffix))
              .toList();
      {
        assertThat(item20.stream().filter(row -> row.path("source_id").asText().equals("INT_CASH")))
            .hasSize(1);
        assertThat(item20.stream().filter(row -> row.path("source_id").asText().equals("CUST_A")))
            .hasSize(2);
        assertThat(
                item20.stream()
                    .filter(row -> row.path("source_id").asText().equals("INT_CASH"))
                    .map(row -> row.path("payload").path("signed_amount").decimalValue())
                    .toList())
            .containsExactly(new BigDecimal("600"));
        assertThat(
                item20.stream()
                    .filter(row -> row.path("source_id").asText().equals("CUST_A"))
                    .map(row -> row.path("payload").path("signed_amount").decimalValue())
                    .toList())
            .containsExactlyInAnyOrder(new BigDecimal("200"), new BigDecimal("400"));
      }
    }

    for (int day : List.of(2, 3)) {
      String dayKey = "D" + day + "-09";
      JsonNode item9Internal = findCatalogueRecord(scenario, "EQUITY_LS", dayKey, "INT_TRD");
      JsonNode item9External = findCatalogueRecord(scenario, "EQUITY_LS", dayKey, "PB_A");
      assertThat(item9Internal.path("payload").path("settlement_date").asText())
          .isEqualTo("2026-12-31");
      assertThat(item9External.path("payload").path("settlement_date").asText())
          .isEqualTo("2027-01-04");
      assertThat(
              context
                  .calendar()
                  .businessDaysBetween(
                      LocalDate.parse(
                          item9Internal.path("payload").path("settlement_date").asText()),
                      LocalDate.parse(
                          item9External.path("payload").path("settlement_date").asText())))
          .isEqualTo(1);
      assertThat(scenario.groundTruth())
          .anySatisfy(
              line -> {
                String[] row = line.split(",", -1);
                if (row.length == 16
                    && row[15].equals("INJ-EQUITY_LS-" + dayKey)
                    && row[2].equals("BASE")) assertThat(row[11]).isEqualTo("1.400000");
              });
    }
  }

  private static JsonNode findCatalogueRecord(
      Scenario scenario, String fund, String accountSuffix, String source) throws Exception {
    return scenario.records().stream()
        .map(SimulatorEvaluationTest::readStatic)
        .filter(
            row ->
                row.path("fund_id").asText().equals(fund)
                    && row.path("payload")
                        .path("account_id")
                        .asText()
                        .equals("INJ-" + fund + "-" + accountSuffix)
                    && row.path("source_id").asText().equals(source))
        .findFirst()
        .orElseThrow();
  }

  private JsonNode read(String raw) {
    try {
      return JSON.readTree(raw);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static JsonNode readStatic(String raw) {
    try {
      return JSON.readTree(raw);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private MatchContext context() throws IOException {
    Path config = Path.of("..", "config");
    try (var rules = Files.newInputStream(config.resolve("match-rules.yml"));
        var xref = Files.newInputStream(config.resolve("reference/security_xref.csv"));
        var holidays = Files.newInputStream(config.resolve("holidays.yml"))) {
      return new MatchContext(
          MatchRules.fromYaml(rules),
          SecurityXref.fromCsv(xref),
          BusinessCalendar.fromYaml(holidays));
    }
  }

  private SeedEvaluation evaluate(Scenario scenario, Matcher matcher, MatchContext context)
      throws Exception {
    Map<String, List<String[]>> expected = grouped(scenario.groundTruth());
    Map<String, String> statuses = runStatuses(scenario.groundTruthRuns());
    List<String> differences = new ArrayList<>();
    Map<ReasonCode, Counts> byReason = new java.util.EnumMap<>(ReasonCode.class);
    int compared = 0;
    int expectedMatches = 0;
    int foundMatches = 0;
    int exactMatches = 0;
    int fieldMismatches = 0;

    for (String fund : SimulatorGenerator.FUNDS)
      for (LocalDate date : SimulatorGenerator.DAYS)
        for (String stage : List.of("BASE", "FINAL")) {
          List<String> active = activeRecords(scenario, fund, date, stage);
          Map<String, MatchResult> results = new HashMap<>();
          for (String type : TYPES) {
            String group = groupKey(fund, date, stage, type);
            String status = statuses.getOrDefault(group, "NO_RUN");
            if (status.equals("NO_RUN")) continue;
            List<String> records = SimulatorGenerator.matchingRows(active, fund, date, type);
            List<MatchRecord> internal = new ArrayList<>(), external = new ArrayList<>();
            for (String raw : records) {
              JsonNode envelope = JSON.readTree(raw);
              MatchRecord record = matchRecord(envelope);
              (record.side() == Side.INT ? internal : external).add(record);
            }
            ReconType reconType = ReconType.valueOf(type);
            List<Break> r2b =
                type.equals("R2A") && results.containsKey(groupKey(fund, date, stage, "R2B"))
                    ? results.get(groupKey(fund, date, stage, "R2B")).breaks()
                    : List.of();
            MatchResult result =
                matcher.match(
                    new MatchInput(reconType, fund, date, internal, external, r2b), context);
            results.put(group, result);
            List<String[]> expectedRows = expected.getOrDefault(group, List.of());
            List<EvalRow> actualRows = resultRows(result);
            compared += expectedRows.size();
            expectedMatches +=
                (int) expectedRows.stream().filter(row -> row[4].equals("MATCH")).count();
            foundMatches +=
                (int) actualRows.stream().filter(row -> row.outcome().equals("MATCH")).count();
            exactMatches += exactMatchCount(expectedRows, actualRows);
            Comparison comparison = compareRows(expectedRows, actualRows, fund, date, stage, type);
            fieldMismatches += comparison.mismatches();
            differences.addAll(comparison.differences());
            countReasonMetrics(expectedRows, actualRows, byReason);
          }
        }

    List<String> report = new ArrayList<>();
    report.add(
        "reason_code,labelled,predicted,true_positive,recall,precision,reason_code_accuracy,expected,found,exact,field_mismatches");
    boolean metricsPass = true;
    for (ReasonCode code : ReasonCode.values()) {
      Counts count = byReason.getOrDefault(code, new Counts());
      double recall = ratio(count.truePositive, count.labelled);
      double precision = ratio(count.truePositive, count.predicted);
      double accuracy = ratio(count.truePositive, count.labelledIdPredictions);
      report.add(
          String.join(
              ",",
              code.name(),
              Integer.toString(count.labelled),
              Integer.toString(count.predicted),
              Integer.toString(count.truePositive),
              decimal(recall),
              decimal(precision),
              decimal(accuracy),
              "",
              "",
              "",
              ""));
      metricsPass &= recall == 1.0 && precision == 1.0 && accuracy == 1.0;
    }
    report.add(
        String.join(
            ",",
            "MATCH",
            "",
            "",
            "",
            "",
            "",
            "",
            Integer.toString(expectedMatches),
            Integer.toString(foundMatches),
            Integer.toString(exactMatches),
            ""));
    report.add(
        String.join(
            ",",
            "FIELD_MISMATCHES",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            Integer.toString(fieldMismatches)));
    boolean passed =
        metricsPass
            && expectedMatches == foundMatches
            && exactMatches == expectedMatches
            && fieldMismatches == 0;
    if (!passed && differences.isEmpty())
      differences.add(
          "summary: metricsPass="
              + metricsPass
              + ", MATCH expected/found/exact="
              + expectedMatches
              + "/"
              + foundMatches
              + "/"
              + exactMatches
              + ", field mismatches="
              + fieldMismatches);
    return new SeedEvaluation(compared, report, differences, passed);
  }

  private static MatchRecord matchRecord(JsonNode envelope) {
    JsonNode p = envelope.path("payload");
    String source = envelope.path("source_id").asText();
    Side side = source.startsWith("INT_") ? Side.INT : Side.EXT;
    String security =
        side == Side.EXT && p.hasNonNull("external_security_id")
            ? p.path("external_security_id").asText()
            : textOrNull(p, "security_id");
    return new MatchRecord(
        envelope.path("message_id").asText(),
        side,
        source,
        envelope.path("fund_id").asText(),
        textOrNull(p, "account_id"),
        security,
        textOrNull(p, "currency"),
        textOrNull(p, "side"),
        dateOrNull(p, "trade_date"),
        dateOrNull(p, "settlement_date"),
        dateOrNull(p, "value_date"),
        decimalOrNull(p, "quantity"),
        decimalOrNull(p, "price"),
        p.hasNonNull("settlement_cash")
            ? decimalOrNull(p, "settlement_cash")
            : decimalOrNull(p, "signed_amount"),
        textOrNull(p, "movement_type"),
        textOrNull(p, "reference"),
        textOrNull(p, "block_id"),
        decimalOrNull(p, "opening_balance"),
        decimalOrNull(p, "closing_balance"));
  }

  private static List<EvalRow> resultRows(MatchResult result) {
    List<EvalRow> rows = new ArrayList<>();
    for (Match match : result.matches())
      rows.add(
          new EvalRow(
              "MATCH",
              match.pass().csv(),
              "",
              "",
              "",
              join(match.internalIds()),
              join(match.externalIds()),
              match.score() == null ? "" : fixed(match.score(), 6),
              match.warnings().stream().sorted().collect(java.util.stream.Collectors.joining("|")),
              "",
              ""));
    for (Break broken : result.breaks())
      rows.add(
          new EvalRow(
              "BREAK",
              broken.pass().csv(),
              broken.reason().name(),
              broken.secondary().stream()
                  .map(Enum::name)
                  .collect(java.util.stream.Collectors.joining("|")),
              broken.explained() == null ? "" : broken.explained() ? "Y" : "N",
              join(broken.internalIds()),
              join(broken.externalIds()),
              "",
              "",
              broken.signedDiff() == null ? "" : fixed(broken.signedDiff(), 2),
              broken.breakKey()));
    return rows;
  }

  private static Comparison compareRows(
      List<String[]> expected,
      List<EvalRow> actual,
      String fund,
      LocalDate date,
      String stage,
      String type) {
    List<EvalRow> unmatched = new ArrayList<>(actual);
    int mismatches = 0;
    List<String> differences = new ArrayList<>();
    for (String[] row : expected) {
      EvalRow match =
          unmatched.stream()
              .filter(candidate -> sameIdentity(row, candidate))
              .min(Comparator.comparingInt(candidate -> identityPreference(row, candidate)))
              .orElse(null);
      if (match == null) {
        mismatches++;
        differences.add(
            location(fund, date, stage, type) + " expected " + describe(row) + "; actual missing");
        continue;
      }
      unmatched.remove(match);
      String[] actualFields = match.fields();
      String[] fieldNames = {
        "outcome",
        "pass",
        "reason_code",
        "secondary",
        "explained",
        "internal_ids",
        "external_ids",
        "score",
        "warning",
        "signed_diff",
        "break_key"
      };
      for (int i = 0; i < actualFields.length; i++)
        if (!row[i + 4].equals(actualFields[i])) {
          mismatches++;
          differences.add(
              location(fund, date, stage, type)
                  + " label="
                  + row[15]
                  + " field="
                  + fieldNames[i]
                  + " expected="
                  + row[i + 4]
                  + " actual="
                  + actualFields[i]);
        }
    }
    for (EvalRow extra : unmatched) {
      mismatches++;
      differences.add(location(fund, date, stage, type) + " unexpected actual " + extra);
    }
    return new Comparison(mismatches, differences);
  }

  private static boolean sameIdentity(String[] expected, EvalRow actual) {
    return expected[4].equals(actual.outcome())
        && expected[9].equals(actual.internalIds())
        && expected[10].equals(actual.externalIds());
  }

  private static int identityPreference(String[] expected, EvalRow actual) {
    int result = expected[5].equals(actual.pass()) ? 0 : 1;
    return result + (expected[6].equals(actual.reason()) ? 0 : 2);
  }

  private static int exactMatchCount(List<String[]> expected, List<EvalRow> actual) {
    List<EvalRow> remaining =
        new ArrayList<>(actual.stream().filter(row -> row.outcome().equals("MATCH")).toList());
    int count = 0;
    for (String[] row : expected)
      if (row[4].equals("MATCH")) {
        int found = -1;
        for (int i = 0; i < remaining.size(); i++) {
          EvalRow candidate = remaining.get(i);
          if (row[5].equals(candidate.pass())
              && row[9].equals(candidate.internalIds())
              && row[10].equals(candidate.externalIds())) {
            found = i;
            break;
          }
        }
        if (found >= 0) {
          count++;
          remaining.remove(found);
        }
      }
    return count;
  }

  private static void countReasonMetrics(
      List<String[]> expected, List<EvalRow> actual, Map<ReasonCode, Counts> metrics) {
    List<String[]> labelled =
        expected.stream().filter(row -> row[4].equals("BREAK") && !row[6].isBlank()).toList();
    List<EvalRow> predicted = actual.stream().filter(row -> row.outcome().equals("BREAK")).toList();
    for (ReasonCode code : ReasonCode.values()) {
      Counts count = metrics.computeIfAbsent(code, ignored -> new Counts());
      List<String[]> expectedCode =
          labelled.stream().filter(row -> row[6].equals(code.name())).toList();
      List<EvalRow> predictedCode =
          predicted.stream().filter(row -> row.reason().equals(code.name())).toList();
      count.labelled += expectedCode.size();
      count.predicted += predictedCode.size();
      for (String[] row : expectedCode) {
        int index = firstPredicted(predictedCode, row, false);
        if (index >= 0) count.truePositive++;
      }
      for (EvalRow row : predictedCode)
        if (labelled.stream().anyMatch(expectedRow -> sameIdSet(expectedRow, row)))
          count.labelledIdPredictions++;
    }
  }

  private static int firstPredicted(
      List<EvalRow> predicted, String[] expected, boolean requireReason) {
    for (int i = 0; i < predicted.size(); i++)
      if (sameIdSet(expected, predicted.get(i))
          && (!requireReason || expected[6].equals(predicted.get(i).reason()))) return i;
    return -1;
  }

  private static boolean sameIdSet(String[] expected, EvalRow actual) {
    return expected[9].equals(actual.internalIds()) && expected[10].equals(actual.externalIds());
  }

  private static List<String> activeRecords(
      Scenario scenario, String fund, LocalDate date, String stage) throws IOException {
    Map<String, String> active = new java.util.TreeMap<>();
    for (String raw : scenario.records()) {
      JsonNode record = JSON.readTree(raw);
      if (record.path("fund_id").asText().equals(fund)
          && record.path("as_of_date").asText().equals(date.toString()))
        active.put(record.path("message_id").asText(), raw);
    }
    if (stage.equals("FINAL")) {
      Map<String, Integer> sequences = new HashMap<>();
      for (String raw : scenario.correctionManifests()) {
        JsonNode manifest = JSON.readTree(raw);
        sequences.put(manifest.path("batch_id").asText(), manifest.path("batch_seq").asInt());
      }
      List<String> corrections =
          scenario.corrections().stream()
              .filter(
                  raw -> {
                    try {
                      JsonNode record = JSON.readTree(raw);
                      return record.path("fund_id").asText().equals(fund)
                          && record.path("as_of_date").asText().equals(date.toString());
                    } catch (IOException e) {
                      throw new IllegalStateException(e);
                    }
                  })
              .sorted(
                  Comparator.comparingInt(
                      raw -> {
                        try {
                          return sequences.getOrDefault(
                              JSON.readTree(raw).path("batch_id").asText(), 1);
                        } catch (IOException e) {
                          throw new IllegalStateException(e);
                        }
                      }))
              .toList();
      for (String raw : corrections) {
        JsonNode correction = JSON.readTree(raw);
        if (!correction.path("corrects").isNull())
          active.remove(correction.path("corrects").asText());
        if (!correction.path("action").asText().equals("CANCEL"))
          active.put(correction.path("message_id").asText(), raw);
      }
    }
    return List.copyOf(active.values());
  }

  private static Map<String, List<String[]>> grouped(List<String> lines) {
    Map<String, List<String[]>> out = new HashMap<>();
    for (String line : lines.stream().skip(1).toList()) {
      String[] row = line.split(",", -1);
      out.computeIfAbsent(
              groupKey(row[0], LocalDate.parse(row[1]), row[2], row[3]),
              ignored -> new ArrayList<>())
          .add(row);
    }
    return out;
  }

  private static Map<String, String> runStatuses(List<String> lines) {
    Map<String, String> out = new HashMap<>();
    for (String line : lines.stream().skip(1).toList()) {
      String[] row = line.split(",", -1);
      out.put(groupKey(row[0], LocalDate.parse(row[1]), row[3], row[2]), row[4]);
    }
    return out;
  }

  private static String groupKey(String fund, LocalDate date, String stage, String type) {
    return fund + "|" + date + "|" + stage + "|" + type;
  }

  private static String textOrNull(JsonNode node, String field) {
    return node.hasNonNull(field) ? node.path(field).asText() : null;
  }

  private static BigDecimal decimalOrNull(JsonNode node, String field) {
    return node.hasNonNull(field) ? node.path(field).decimalValue() : null;
  }

  private static LocalDate dateOrNull(JsonNode node, String field) {
    return node.hasNonNull(field) ? LocalDate.parse(node.path(field).asText()) : null;
  }

  private static String join(List<String> ids) {
    return ids.stream().sorted().collect(java.util.stream.Collectors.joining("|"));
  }

  private static String fixed(BigDecimal value, int scale) {
    return value.setScale(scale, RoundingMode.HALF_UP).toPlainString();
  }

  private static double ratio(int numerator, int denominator) {
    return denominator == 0 ? 1.0 : (double) numerator / denominator;
  }

  private static String decimal(double value) {
    return BigDecimal.valueOf(value).setScale(6, RoundingMode.HALF_UP).toPlainString();
  }

  private static String location(String f, LocalDate d, String s, String t) {
    return f + " " + d + " " + s + " " + t;
  }

  private static String describe(String[] row) {
    return row[4] + "/" + row[5] + "/" + row[6] + " ids=" + row[9] + "|" + row[10] + " label="
        + row[15];
  }

  private record EvalRow(
      String outcome,
      String pass,
      String reason,
      String secondary,
      String explained,
      String internalIds,
      String externalIds,
      String score,
      String warning,
      String signedDiff,
      String breakKey) {
    String[] fields() {
      return new String[] {
        outcome,
        pass,
        reason,
        secondary,
        explained,
        internalIds,
        externalIds,
        score,
        warning,
        signedDiff,
        breakKey
      };
    }
  }

  private record Comparison(int mismatches, List<String> differences) {}

  private record SeedEvaluation(
      int rowsCompared, List<String> reportRows, List<String> differences, boolean passed) {
    String csv() {
      return String.join("\n", reportRows) + "\n";
    }
  }

  private static final class Counts {
    int labelled, predicted, truePositive, labelledIdPredictions;
  }
}
