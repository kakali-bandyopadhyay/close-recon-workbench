package dev.closerecon.service.runs;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.closerecon.core.ageing.Episode;
import dev.closerecon.core.ageing.EpisodeProjector;
import dev.closerecon.core.ageing.OverdueTiming;
import dev.closerecon.core.ageing.RunView;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchContext;
import dev.closerecon.core.match.MatchRules;
import dev.closerecon.core.match.SecurityXref;
import dev.closerecon.core.model.AborPositionRecord;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.LotStatus;
import dev.closerecon.core.model.MessageIdentity;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.model.RunStatus;
import dev.closerecon.core.model.SourceId;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.valuation.SecurityTerms;
import dev.closerecon.core.valuation.ValuationBridge;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import dev.closerecon.simulator.gen.BookScenarioGenerator;
import dev.closerecon.simulator.gen.Csv;
import dev.closerecon.simulator.gen.Scenario;
import dev.closerecon.simulator.gen.SimulatorGenerator;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Compares the position-valuation and tax-lot calculation with the simulator's labelled truth. */
@Tag("eval")
class BookEvaluationTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Path CONFIG = Path.of("..", "config");
  private static final List<LocalDate> DAYS = SimulatorGenerator.DAYS;
  private static final List<ReconType> TYPES = List.of(ReconType.R4, ReconType.R5);
  private static final String LATE_FUND = "EQUITY_LS";
  private static final LocalDate LATE_DATE = LocalDate.parse("2026-12-24");
  private static final List<String> SCOPE = List.of("stage", "fund_id", "as_of_date", "recon_type");
  private static final List<String> COMPARED = List.of("outcome", "pass", "reason_code", "component",
      "internal_ids", "external_ids", "score", "usd_effect", "usd_effect_status", "owner", "break_key",
      "overdue_timing", "secondary");

  private record Run(String fund, LocalDate date, ReconType type, ActiveSet input, BookCalculation result) {}

  @Test
  void threeSeedsEqualTheLabelledTruth() throws Exception {
    var references = references();
    for (long seed : List.of(42L, 7L, 1234L)) {
      Scenario scenario = new BookScenarioGenerator(CONFIG).generate(seed);
      List<Run> runs = runs(scenario, references);
      List<Map<String, String>> expected = Csv.rows(scenario.groundTruth());
      List<Map<String, String>> actual = rows(scenario, runs, references);
      List<String> differences = differences(expected, actual);

      Path output = Path.of("..", "runs", "sim", "books-" + seed);
      scenario.writeTo(output);
      Files.write(output.resolve("eval_report.csv"), report(expected, actual, differences.size()));
      List<String> metrics = metrics(runs, references.matchContext().calendar());
      Files.write(output.resolve("metrics.csv"), metrics);

      assertThat(differences.stream().limit(20)).as("seed %d: first differences", seed).isEmpty();
      assertThat(actual).hasSameSizeAs(expected);
      assertThat(checks(runs)).as("seed %d: checks", seed)
          .containsExactlyInAnyOrderElementsOf(scenario.groundTruthChecks().stream().skip(1).toList());
      assertThat(runs).allSatisfy(run -> assertThat(run.result().warnings()).isEmpty());
      runs.forEach(this::assertBridgesAddUp);
      assertThat(metrics.stream().filter(line -> line.contains(",timing,"))).containsExactlyInAnyOrder(
          "R4,2026-12-28,timing,cleared_next_day,1", "R4,2026-12-29,timing,overdue,1");
    }
  }

  @Test
  void theComparisonReportsChangedMissingAndInventedRows() throws Exception {
    var references = references();
    Scenario scenario = new BookScenarioGenerator(CONFIG).generate(42);
    List<Map<String, String>> actual = rows(scenario, runs(scenario, references), references);
    List<Map<String, String>> expected = new ArrayList<>(Csv.rows(scenario.groundTruth()));
    Map<String, String> changed = expected.stream().filter(row -> "542.00".equals(row.get("usd_effect")))
        .findFirst().orElseThrow();
    changed.put("usd_effect", "542.01");
    Map<String, String> removed = expected.stream()
        .filter(row -> "LOT_COST_DIFF".equals(row.get("reason_code"))).findFirst().orElseThrow();
    expected.remove(removed);
    Map<String, String> invented = new HashMap<>(removed);
    invented.put("break_key", "0".repeat(64));
    expected.add(invented);

    assertThat(differences(expected, actual)).hasSize(3)
        .anyMatch(d -> d.startsWith("usd_effect: expected 542.01, actual 542.00"))
        .anyMatch(d -> d.startsWith("not expected") && d.contains(removed.get("break_key")))
        .anyMatch(d -> d.startsWith("not found") && d.contains("0".repeat(64)));
  }

  // Calculation

  private static List<Run> runs(Scenario scenario, RunReferenceDataLoader.LoadedReferences references)
      throws Exception {
    List<JsonNode> messages = new ArrayList<>();
    for (String raw : scenario.records()) messages.add(JSON.readTree(raw));
    List<Run> runs = new ArrayList<>();
    for (String fund : SimulatorGenerator.FUNDS)
      for (LocalDate date : DAYS)
        for (ReconType type : TYPES) runs.add(run(messages, fund, date, type, references));
    return runs;
  }

  private static Run run(List<JsonNode> messages, String fund, LocalDate date, ReconType type,
      RunReferenceDataLoader.LoadedReferences references) {
    LocalDate previous = references.matchContext().calendar().previousBusinessDay(date);
    ActiveSet input = activeSet(messages, fund, date);
    return new Run(fund, date, type, input,
        BookCalculation.calculate(type, fund, date, input, activeSet(messages, fund, previous), references));
  }

  /** The rows of all runs, and those of the late stage with its correction applied. */
  private static List<Map<String, String>> rows(Scenario scenario, List<Run> runs,
      RunReferenceDataLoader.LoadedReferences references) throws Exception {
    List<Map<String, String>> rows = new ArrayList<>();
    BusinessCalendar calendar = references.matchContext().calendar();
    for (Run run : runs) rows.addAll(rows("BASE", run, runs, calendar));

    Map<String, JsonNode> messages = new LinkedHashMap<>();
    for (String raw : scenario.records()) {
      JsonNode message = JSON.readTree(raw);
      messages.put(message.path("message_id").asText(), message);
    }
    for (String raw : scenario.late()) {
      JsonNode message = JSON.readTree(raw);
      assertThat(messages.remove(message.path("corrects").asText())).as("corrected record").isNotNull();
      messages.put(message.path("message_id").asText(), message);
    }
    for (ReconType type : TYPES) {
      Run late = run(List.copyOf(messages.values()), LATE_FUND, LATE_DATE, type, references);
      List<Run> history = new ArrayList<>(runs);
      history.removeIf(r -> r.fund().equals(LATE_FUND) && r.type() == type && r.date().equals(LATE_DATE));
      history.add(late);
      rows.addAll(rows("LATE", late, history, calendar));
    }
    return rows;
  }

  private static List<Map<String, String>> rows(String stage, Run run, List<Run> history, BusinessCalendar calendar) {
    List<Map<String, String>> rows = new ArrayList<>();
    for (Match match : run.result().matches()) {
      Map<String, String> row = scope(stage, run);
      row.put("outcome", "MATCH");
      row.put("pass", match.pass().csv());
      row.put("internal_ids", String.join("|", match.internalIds()));
      row.put("external_ids", String.join("|", match.externalIds()));
      row.put("score", match.score() == null ? "" : match.score().setScale(6, RoundingMode.HALF_EVEN).toPlainString());
      rows.add(row);
    }
    Set<String> overdue = overdueKeys(run, history, calendar);
    for (var valued : run.result().breaks()) {
      var core = valued.row().core();
      Map<String, String> row = scope(stage, run);
      row.put("outcome", "BREAK");
      row.put("pass", core.pass().csv());
      row.put("reason_code", core.reason().name());
      row.put("component", valued.row().component() == null ? "" : valued.row().component());
      row.put("internal_ids", String.join("|", core.internalIds()));
      row.put("external_ids", String.join("|", core.externalIds()));
      row.put("usd_effect", money(valued.effect().usdEffect()));
      row.put("usd_effect_status", valued.effect().status().name());
      row.put("owner", valued.owner());
      row.put("overdue_timing", overdue.contains(core.breakKey()) ? "Y" : "N");
      row.put("break_key", core.breakKey());
      row.put("secondary", core.secondary().stream().map(Enum::name).collect(Collectors.joining("|")));
      row.put("details", details(valued.row().details()));
      rows.add(row);
    }
    return rows;
  }

  private static Map<String, String> scope(String stage, Run run) {
    Map<String, String> row = new HashMap<>();
    row.put("stage", stage);
    row.put("fund_id", run.fund());
    row.put("as_of_date", run.date().toString());
    row.put("recon_type", run.type().name());
    return row;
  }

  private static List<Episode> episodes(Run run, List<Run> history) {
    List<RunView> views = history.stream()
        .filter(r -> r.fund().equals(run.fund()) && r.type() == run.type() && !r.date().isAfter(run.date()))
        .map(r -> new RunView(r.date().toString(), r.date(), 1, RunStatus.COMPLETE, r.result().breaks().stream()
            .map(b -> b.row().core().breakKey()).collect(Collectors.toSet()))).toList();
    return EpisodeProjector.project(views, Map.of());
  }

  private static Set<String> overdueKeys(Run run, List<Run> history, BusinessCalendar calendar) {
    Map<String, ReasonCode> reasons = new HashMap<>();
    for (Run r : history)
      if (r.fund().equals(run.fund()) && r.type() == run.type())
        for (var valued : r.result().breaks())
          reasons.put(r.date() + valued.row().core().breakKey(), valued.row().core().reason());
    return episodes(run, history).stream().filter(e -> e.contains(run.date()))
        .filter(e -> OverdueTiming.isOverdue(e, reasons.get(e.firstSeen() + e.breakKey()), run.date(), calendar))
        .map(Episode::breakKey).collect(Collectors.toSet());
  }

  // Comparison

  private static List<String> differences(List<Map<String, String>> expected, List<Map<String, String>> actual) {
    Map<String, Map<String, String>> open = new LinkedHashMap<>();
    for (var row : actual) assertThat(open.put(identity(row), row)).as("duplicate " + identity(row)).isNull();
    List<String> differences = new ArrayList<>();
    for (var row : expected) {
      Map<String, String> found = open.remove(identity(row));
      if (found == null) {
        differences.add("not found: " + identity(row));
        continue;
      }
      for (String column : COMPARED) {
        String wanted = row.getOrDefault(column, "");
        String got = found.getOrDefault(column, "");
        if (!wanted.equals(got)) differences.add(difference(column, wanted, got, row));
      }
      String wantedDetails = row.getOrDefault("details", "");
      if (wantedDetails.isEmpty()) continue;
      List<String> gotDetails = List.of(found.get("details").split(";"));
      for (String detail : wantedDetails.split(";"))
        if (!gotDetails.contains(detail)) differences.add(difference("details", detail, found.get("details"), row));
    }
    open.keySet().forEach(identity -> differences.add("not expected: " + identity));
    return differences;
  }

  private static String difference(String column, String wanted, String got, Map<String, String> row) {
    return column + ": expected " + wanted + ", actual " + got + " in " + identity(row);
  }

  /** A break is identified by its key, a match by its records. */
  private static String identity(Map<String, String> row) {
    return SCOPE.stream().map(row::get).collect(Collectors.joining(" ")) + " " + ("BREAK".equals(row.get("outcome"))
        ? "break " + row.get("break_key") : "match " + row.get("internal_ids") + " " + row.get("external_ids"));
  }

  private static String details(Map<String, Object> details) {
    return details.entrySet().stream().map(e -> e.getKey() + "=" + display(e.getValue()))
        .collect(Collectors.joining(";"));
  }

  private static String display(Object value) {
    if (value instanceof BigDecimal number) return number.stripTrailingZeros().toPlainString();
    if (value instanceof List<?> items)
      return items.stream().map(item -> (Map<?, ?>) item)
          .map(item -> item.get("book") + "." + item.get("field") + "=" + display(item.get("value")))
          .collect(Collectors.joining(","));
    return String.valueOf(value);
  }

  private static List<String> checks(List<Run> runs) {
    return runs.stream().flatMap(run -> run.result().checks().stream().map(check -> String.join(",",
        run.fund(), run.date().toString(), run.type().name(), check.code(), check.severity().name()))).toList();
  }

  private void assertBridgesAddUp(Run run) {
    Map<String, Set<String>> components = new HashMap<>();
    for (var valued : run.result().breaks())
      components.computeIfAbsent(valued.row().core().accountId() + valued.row().core().securityOrRef()
          + valued.row().core().ccy(), k -> new HashSet<>()).add(String.valueOf(valued.row().component()));
    for (ValuationBridge bridge : run.result().bridges()) {
      if (!bridge.available()) continue;
      String name = run.fund() + " " + run.date() + " " + bridge.accountId();
      BigDecimal effects = bridge.qtyEffectUsd().add(bridge.priceEffectUsd()).add(bridge.fxEffectUsd());
      assertThat(effects).as(name).isEqualByComparingTo(bridge.mvIborUsd().subtract(bridge.mvAborUsd()));
      Set<String> broken = components.getOrDefault(
          bridge.accountId() + bridge.securityId() + bridge.ccy(), Set.of());
      BigDecimal unattributed = BigDecimal.ZERO;
      if (!broken.contains("QTY")) unattributed = unattributed.add(bridge.qtyEffectUsd());
      if (!broken.contains("PRICE")) unattributed = unattributed.add(bridge.priceEffectUsd());
      if (!broken.contains("FX")) unattributed = unattributed.add(bridge.fxEffectUsd());
      assertThat(bridge.unattributedUsd()).as(name).isEqualByComparingTo(unattributed);
      if ("BK-E16".equals(bridge.accountId())) assertThat(unattributed).as(name).isEqualByComparingTo("22");
    }
  }

  // Reports

  private static List<String> report(
      List<Map<String, String>> expected, List<Map<String, String>> actual, int mismatches) {
    List<String> lines = new ArrayList<>();
    lines.add("recon_type,reason_code,component,labelled,predicted,true_positive,recall,precision,"
        + "reason_code_accuracy,expected,found,exact,field_mismatches");
    Map<String, Map<String, String>> actualByIdentity = actual.stream()
        .collect(Collectors.toMap(BookEvaluationTest::identity, Function.identity()));
    Function<Map<String, String>, String> group =
        row -> row.get("recon_type") + "," + row.get("reason_code") + "," + row.get("component");
    Map<String, List<Map<String, String>>> labelled = breaks(expected).collect(Collectors.groupingBy(group));
    Map<String, List<Map<String, String>>> predicted = breaks(actual).collect(Collectors.groupingBy(group));
    Set<String> groups = new TreeSet<>(labelled.keySet());
    groups.addAll(predicted.keySet());
    for (String name : groups) {
      List<Map<String, String>> wanted = labelled.getOrDefault(name, List.of());
      int predictions = predicted.getOrDefault(name, List.of()).size();
      long keyFound = wanted.stream().filter(row -> actualByIdentity.containsKey(identity(row))).count();
      long correct = wanted.stream().filter(row -> actualByIdentity.containsKey(identity(row)))
          .filter(row -> group.apply(actualByIdentity.get(identity(row))).equals(name)).count();
      lines.add(name + "," + wanted.size() + "," + predictions + "," + correct + ","
          + ratio(correct, wanted.size(), 6) + "," + ratio(correct, predictions, 6) + ","
          + ratio(correct, keyFound, 6) + ",,,,");
    }
    for (ReconType type : TYPES) {
      List<Map<String, String>> wanted = matches(expected, type);
      long exact = wanted.stream().filter(row -> {
        var found = actualByIdentity.get(identity(row));
        return found != null && COMPARED.stream()
            .allMatch(c -> row.getOrDefault(c, "").equals(found.getOrDefault(c, "")));
      }).count();
      lines.add(type + ",MATCH,,,,,,,," + wanted.size() + "," + matches(actual, type).size() + "," + exact + ",");
    }
    lines.add(",FIELD_MISMATCHES,,,,,,,,,,," + mismatches);
    return lines;
  }

  private static Stream<Map<String, String>> breaks(List<Map<String, String>> rows) {
    return rows.stream().filter(row -> "BREAK".equals(row.get("outcome")));
  }

  private static List<Map<String, String>> matches(List<Map<String, String>> rows, ReconType type) {
    return rows.stream().filter(row -> "MATCH".equals(row.get("outcome")))
        .filter(row -> type.name().equals(row.get("recon_type"))).toList();
  }

  /** Counts over all funds for each reconciliation type and day; the late stage is left out. */
  private static List<String> metrics(List<Run> runs, BusinessCalendar calendar) {
    List<String> lines = new ArrayList<>();
    lines.add("recon_type,as_of_date,metric,key,value");
    for (ReconType type : TYPES)
      for (LocalDate date : DAYS) {
        Map<String, BigDecimal> values = new TreeMap<>();
        long matched = 0;
        long compared = 0;
        for (Run run : runs) {
          if (run.type() != type || !run.date().equals(date)) continue;
          countRecords(run, values);
          Set<String> matchedIds = new HashSet<>();
          for (Match match : run.result().matches()) {
            add(values, "match_rows," + match.pass().csv(), 1);
            add(values, "internal_records_matched," + match.pass().csv(), match.internalIds().size());
            matchedIds.addAll(match.internalIds());
          }
          Set<String> comparedIds = new HashSet<>(matchedIds);
          for (var valued : run.result().breaks()) {
            var core = valued.row().core();
            comparedIds.addAll(core.internalIds());
            add(values, "breaks," + core.reason() + "|" + valued.owner(), 1);
            if (valued.effect().usdEffect() == null) add(values, "breaks_without_effect," + core.reason(), 1);
            else values.merge("usd_effect_abs,"
                + (valued.row().component() == null ? core.reason().name() : valued.row().component()),
                valued.effect().usdEffect().abs(), BigDecimal::add);
          }
          matched += matchedIds.size();
          compared += comparedIds.size();
          for (Episode episode : episodes(run, runs))
            if (episode.contains(date))
              add(values, "open_by_age," + (calendar.businessDaysBetween(episode.firstSeen(), date) <= 1
                  ? "0-1" : "2-5"), 1);
          add(values, "timing,overdue", overdueKeys(run, runs, calendar).size());
          add(values, "timing,cleared_next_day", clearedTiming(run, runs, calendar));
        }
        String prefix = type + "," + date + ",";
        values.forEach((name, value) -> {
          if (value.signum() != 0 || !name.startsWith("timing"))
            lines.add(prefix + name + "," + (name.startsWith("usd_effect_abs") ? money(value) : value.toPlainString()));
        });
        lines.add(prefix + "auto_match_rate,," + ratio(matched, compared, 4));
      }
    return lines;
  }

  private static void countRecords(Run run, Map<String, BigDecimal> values) {
    ActiveSet input = run.input();
    if (run.type() == ReconType.R4) add(values, "records_in,INT_POS", input.positions().size());
    add(values, "records_in,INT_TRD", input.trades().size());
    add(values, "records_in,INT_IBOR", input.iborLots().size() + input.iborValuations().size());
    add(values, "records_in,ABOR", input.aborLots().size() + input.aborPositions().size());
  }

  private static long clearedTiming(Run run, List<Run> runs, BusinessCalendar calendar) {
    LocalDate previous = calendar.previousBusinessDay(run.date());
    Set<String> today = run.result().breaks().stream().map(b -> b.row().core().breakKey()).collect(Collectors.toSet());
    return runs.stream().filter(r -> r.fund().equals(run.fund()) && r.type() == run.type() && r.date().equals(previous))
        .flatMap(r -> r.result().breaks().stream()).map(b -> b.row().core())
        .filter(core -> core.reason() == ReasonCode.TIMING_EXPLAINED && !today.contains(core.breakKey())).count();
  }

  private static void add(Map<String, BigDecimal> values, String name, long count) {
    values.merge(name, BigDecimal.valueOf(count), BigDecimal::add);
  }

  private static String ratio(long part, long whole, int scale) {
    if (whole == 0) return "";
    return BigDecimal.valueOf(part).divide(BigDecimal.valueOf(whole), scale, RoundingMode.HALF_EVEN).toPlainString();
  }

  private static String money(BigDecimal value) {
    return value == null ? "" : value.setScale(2, RoundingMode.HALF_EVEN).toPlainString();
  }

  // Input

  private static ActiveSet activeSet(List<JsonNode> messages, String fund, LocalDate date) {
    List<PositionRecord> positions = new ArrayList<>();
    List<TradeRecord> trades = new ArrayList<>();
    List<LotRecord> iborLots = new ArrayList<>();
    List<LotRecord> aborLots = new ArrayList<>();
    List<IborValuationRecord> valuations = new ArrayList<>();
    List<AborPositionRecord> aborPositions = new ArrayList<>();
    for (JsonNode message : messages) {
      if (!fund.equals(message.path("fund_id").asText())
          || !date.toString().equals(message.path("as_of_date").asText())) continue;
      JsonNode p = message.path("payload");
      FeedRecord feed = new FeedRecord(
          new MessageIdentity(UUID.fromString(message.path("message_id").asText()), null, null, ""),
          SourceId.valueOf(message.path("source_id").asText()), fund, date, message.path("record_type").asText(),
          text(p, "account_id"), text(p, "security_id"), text(p, "currency"), "",
          UUID.fromString(message.path("batch_id").asText()));
      switch (feed.recordType()) {
        case "POSITION" -> positions.add(new PositionRecord(feed, number(p, "quantity"), number(p, "price")));
        case "TRADE_ALLOCATION" -> trades.add(new TradeRecord(feed, text(p, "trade_id"), text(p, "block_id"),
            text(p, "side"), LocalDate.parse(text(p, "trade_date")), LocalDate.parse(text(p, "settlement_date")),
            number(p, "quantity"), number(p, "price"), number(p, "settlement_cash"), time(p, "trade_time"),
            text(p, "lot_ref")));
        case "IBOR_LOT" -> iborLots.add(lot(feed, p));
        case "ABOR_LOT" -> aborLots.add(lot(feed, p));
        case "IBOR_VALUATION" -> valuations.add(new IborValuationRecord(feed, number(p, "price"),
            text(p, "price_source"), time(p, "price_time"), number(p, "fx_to_usd"), number(p, "accrued_interest"),
            text(p, "day_count")));
        case "ABOR_POSITION" -> aborPositions.add(new AborPositionRecord(feed, number(p, "quantity"),
            number(p, "book_cost"), number(p, "price"), text(p, "price_source"), time(p, "price_time"),
            number(p, "fx_to_usd"), number(p, "accrued_interest"), text(p, "day_count")));
        default -> throw new IllegalArgumentException("Unknown record type " + feed.recordType());
      }
    }
    return new ActiveSet(positions, trades, List.of(), List.of(), iborLots, aborLots, valuations, aborPositions,
        List.of(), List.of(), List.of());
  }

  private static LotRecord lot(FeedRecord feed, JsonNode p) {
    return new LotRecord(feed, text(p, "lot_id"), LocalDate.parse(text(p, "open_trade_date")),
        time(p, "open_trade_time"), p.path("open_seq").asLong(), number(p, "open_qty"), number(p, "unit_cost"),
        number(p, "remaining_qty"), number(p, "relieved_qty_today"), LotStatus.valueOf(text(p, "status")));
  }

  private static String text(JsonNode p, String name) {
    return p.hasNonNull(name) ? p.get(name).asText() : null;
  }

  private static BigDecimal number(JsonNode p, String name) {
    return p.hasNonNull(name) ? p.get(name).decimalValue() : null;
  }

  private static Instant time(JsonNode p, String name) {
    return p.hasNonNull(name) ? Instant.parse(p.get(name).asText()) : null;
  }

  private static RunReferenceDataLoader.LoadedReferences references() throws Exception {
    ObjectMapper yaml = new ObjectMapper(new YAMLFactory());
    MatchContext context = new MatchContext(MatchRules.fromYaml(open("match-rules.yml")),
        SecurityXref.fromCsv(open("reference/security_xref.csv")), BusinessCalendar.fromYaml(open("holidays.yml")));
    Map<RunReferenceDataLoader.FxKey, BigDecimal> rates = new HashMap<>();
    for (var row : reference("fx_rates.csv"))
      rates.put(new RunReferenceDataLoader.FxKey(LocalDate.parse(row.get("rate_date")), row.get("from_ccy")),
          new BigDecimal(row.get("rate")));
    JsonNode ownership = yaml.readTree(open("ownership.yml"));
    Map<String, String> owners = new HashMap<>();
    ownership.path("owners").properties().forEach(e -> owners.put(e.getKey(), e.getValue().asText()));
    owners.put("default", ownership.path("default").asText());
    Set<String> bonds = reference("securities.csv").stream().filter(row -> "BOND".equals(row.get("asset_type")))
        .map(row -> row.get("security_id")).collect(Collectors.toSet());
    return new RunReferenceDataLoader.LoadedReferences(context, rates,
        SecurityTerms.fromCsv(open("reference/security_terms.csv")), owners,
        yaml.readValue(open("expected-sources.yml"), ExpectedSources.class), bonds);
  }

  private static InputStream open(String name) throws Exception {
    return Files.newInputStream(CONFIG.resolve(name));
  }

  private static List<Map<String, String>> reference(String name) throws Exception {
    return Csv.rows(Files.readAllLines(CONFIG.resolve("reference").resolve(name)));
  }
}
