package dev.closerecon.simulator.gen;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.hash.ContentHash.MessageDigestRow;
import dev.closerecon.simulator.SimulatorApplication;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Feeds of the internal and the accounting book: a fixed catalogue of labelled cases plus seeded
 * positions on which both books agree. The scenario has no custodian, prime-broker or cash feeds.
 */
public final class BookScenarioGenerator {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final List<LocalDate> DAYS = SimulatorGenerator.DAYS;
  private static final LocalDate FIRST_OPEN_DATE = LocalDate.parse("2026-10-01");
  private static final String LATE_FUND = "EQUITY_LS";
  private static final LocalDate LATE_DATE = LocalDate.parse("2026-12-24");
  private static final Set<String> NOT_IN_PAYLOAD =
      Set.of("fund_id", "case_id", "as_of_date", "phase", "record_type", "record_key", "corrects_key");
  private static final Set<String> NUMBERS =
      Set.of("quantity", "price", "fx_to_usd", "accrued_interest", "book_cost", "open_seq", "open_qty",
          "unit_cost", "remaining_qty", "relieved_qty_today");

  private final BusinessCalendar calendar;
  private final Map<String, String> currencies = new HashMap<>();
  private final Map<String, Map<String, String>> bondTerms = new HashMap<>();
  private final Map<String, String> fxRates = new HashMap<>();

  public BookScenarioGenerator(Path configDirectory) {
    Path reference = configDirectory.resolve("reference");
    try (var holidays = Files.newInputStream(configDirectory.resolve("holidays.yml"))) {
      calendar = BusinessCalendar.fromYaml(holidays);
      for (var row : Csv.rows(Files.readAllLines(reference.resolve("securities.csv"))))
        currencies.put(row.get("security_id"), row.get("currency"));
      for (var row : Csv.rows(Files.readAllLines(reference.resolve("security_terms.csv"))))
        bondTerms.put(row.get("security_id"), row);
      for (var row : Csv.rows(Files.readAllLines(reference.resolve("fx_rates.csv"))))
        fxRates.put(row.get("rate_date") + "|" + row.get("from_ccy"), row.get("rate"));
    } catch (IOException e) {
      throw new UncheckedIOException("Could not read configuration from " + configDirectory, e);
    }
  }

  public Scenario generate(long seed) {
    List<Map<String, String>> records = new ArrayList<>(Csv.rows(catalogue("book_input.csv")));
    List<String> expected = catalogue("book_expected.csv");
    List<String> header = Csv.cells(expected.getFirst());
    List<Map<String, String>> truth = new ArrayList<>();
    for (var row : Csv.rows(expected)) truth.add(withMessageIds(seed, row));
    for (CleanPosition position : cleanPositions(seed)) addClean(seed, position, records, truth);
    addLateStage(truth);

    Phase base = encode(seed, "BASE", records);
    Phase late = encode(seed, "LATE", records);
    List<String> plan = new ArrayList<>();
    plan.add("phase,order,topic,key,message_id");
    plan.addAll(base.plan());
    plan.addAll(late.plan());
    List<String> runs = new ArrayList<>();
    runs.add("fund_id,as_of_date,recon_type,stage,expected_status,blocking_reason");
    for (String fund : SimulatorGenerator.FUNDS)
      for (LocalDate date : DAYS)
        for (String type : List.of("R4", "R5")) runs.add(fund + "," + date + "," + type + ",BASE,COMPLETE,");
    List<String> truthLines = new ArrayList<>();
    truthLines.add(expected.getFirst());
    truth.forEach(row -> truthLines.add(Csv.line(header, row)));
    return new Scenario(seed, base.records(), base.manifests(), truthLines, runs, episodes(truth), plan,
        List.of(), List.of(), List.of(), List.of(), late.records(), late.manifests(),
        catalogue("book_checks_expected.csv"));
  }

  private static List<String> catalogue(String name) {
    try (var input = BookScenarioGenerator.class.getResourceAsStream("/catalogue/" + name)) {
      Objects.requireNonNull(input, "Missing resource /catalogue/" + name);
      return new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8)).lines().toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Positions on which both books agree

  private record CleanPosition(
      String fund, int number, String security, String currency, int[] lotQuantities, BigDecimal[] unitCosts,
      LocalDate[] openDates, BigDecimal price, int saleDay, int saleQuantity) {
    String name() {
      return fund.substring(0, 2) + "-F" + number;
    }
  }

  private List<CleanPosition> cleanPositions(long seed) {
    List<CleanPosition> positions = new ArrayList<>();
    addCleanPositions(seed, "EQUITY_LS", 101, 157, positions);
    addCleanPositions(seed, "CREDIT", 1504, 1530, positions);
    addCleanPositions(seed, "CREDIT", 101, 125, positions);
    addCleanPositions(seed, "GLOBAL_MACRO", 101, 153, positions);
    return positions;
  }

  private void addCleanPositions(long seed, String fund, int first, int last, List<CleanPosition> positions) {
    for (int number = first; number <= last; number++) {
      Random random = new Random((seed + "|books|" + fund + "|" + number).hashCode());
      String security = SimulatorGenerator.isin(number);
      boolean bond = bondTerms.containsKey(security);
      int lots = 1 + random.nextInt(3);
      int[] quantities = new int[lots];
      BigDecimal[] costs = new BigDecimal[lots];
      LocalDate[] dates = new LocalDate[lots];
      for (int i = 0; i < lots; i++) {
        quantities[i] = 100 + random.nextInt(1_400);
        costs[i] = cents(bond ? 9_000 + random.nextInt(2_000) : 1_000 + random.nextInt(19_000));
        dates[i] = FIRST_OPEN_DATE.plusDays(20L * i + random.nextInt(20));
      }
      BigDecimal price = cents(bond ? 9_500 + random.nextInt(1_000) : 1_000 + random.nextInt(19_000));
      int saleDay = -1;
      int saleQuantity = 0;
      if ((number - first) % 5 == 4) {
        saleDay = random.nextInt(DAYS.size());
        // With several lots the sale closes the oldest one and takes a part of the next.
        saleQuantity = lots > 1 ? quantities[0] + 1 + random.nextInt(quantities[1] - 1)
            : 1 + random.nextInt(quantities[0] - 1);
      }
      positions.add(new CleanPosition(fund, number, security, currencies.get(security), quantities, costs,
          dates, price, saleDay, saleQuantity));
    }
  }

  private void addClean(
      long seed, CleanPosition p, List<Map<String, String>> records, List<Map<String, String>> truth) {
    int[] held = p.lotQuantities().clone();
    for (int d = 0; d < DAYS.size(); d++) {
      LocalDate date = DAYS.get(d);
      String key = p.name() + "-D" + (d + 1) + "-";
      String aborSecurity = "AB-" + String.format("%04d", p.number());
      BigDecimal price = p.price().add(cents(25 * d));
      int[] relieved = new int[held.length];
      if (d == p.saleDay()) {
        relieveOldestFirst(held, relieved, p.saleQuantity());
        records.add(record(p, date, "TRADE_ALLOCATION", key + "SELL", p.security(), Map.of(
            "side", "SELL", "quantity", Integer.toString(p.saleQuantity()), "price", price.toPlainString(),
            "trade_time", date + "T15:00:00Z")));
      }
      int quantity = Arrays.stream(held).sum();
      BigDecimal bookCost = BigDecimal.ZERO;
      for (int i = 0; i < held.length; i++)
        bookCost = bookCost.add(p.unitCosts()[i].multiply(BigDecimal.valueOf(held[i])));

      Map<String, String> valuation = new LinkedHashMap<>();
      valuation.put("price", price.toPlainString());
      valuation.put("price_source", "VENDOR_A");
      valuation.put("price_time", date + "T20:00:00Z");
      valuation.put("fx_to_usd", "USD".equals(p.currency()) ? "1" : fxRates.get(date + "|" + p.currency()));
      if (bondTerms.containsKey(p.security())) {
        valuation.put("accrued_interest", accruedInterest(p.security(), quantity, date).toPlainString());
        valuation.put("day_count", bondTerms.get(p.security()).get("day_count"));
      }
      Map<String, String> aborPosition = new LinkedHashMap<>(valuation);
      aborPosition.put("quantity", Integer.toString(quantity));
      aborPosition.put("book_cost", bookCost.toPlainString());
      records.add(record(p, date, "POSITION", key + "POS", p.security(),
          Map.of("quantity", Integer.toString(quantity), "price", price.toPlainString())));
      records.add(record(p, date, "IBOR_VALUATION", key + "VAL", p.security(), valuation));
      records.add(record(p, date, "ABOR_POSITION", key + "APOS", aborSecurity, aborPosition));
      truth.add(cleanMatch(p, date, "R4", id(seed, key + "POS"), id(seed, key + "APOS")));

      for (int i = 0; i < held.length; i++) {
        if (held[i] + relieved[i] == 0) continue;
        String iborLot = p.name() + "-" + (i + 1);
        String aborLot = p.name() + "-A" + (i + 1);
        Map<String, String> lot = new LinkedHashMap<>();
        lot.put("open_trade_date", p.openDates()[i].toString());
        lot.put("open_seq", Integer.toString(i + 1));
        lot.put("open_qty", Integer.toString(p.lotQuantities()[i]));
        lot.put("unit_cost", p.unitCosts()[i].toPlainString());
        lot.put("remaining_qty", Integer.toString(held[i]));
        lot.put("relieved_qty_today", Integer.toString(relieved[i]));
        lot.put("status", held[i] == 0 ? "CLOSED_TODAY" : "OPEN");
        lot.put("lot_id", iborLot);
        records.add(record(p, date, "IBOR_LOT", key + "I" + (i + 1), p.security(), lot));
        lot.put("lot_id", aborLot);
        records.add(record(p, date, "ABOR_LOT", key + "A" + (i + 1), aborSecurity, lot));
        if (held[i] > 0) truth.add(cleanMatch(p, date, "R5", "I:" + iborLot, "A:" + aborLot));
      }
    }
  }

  private static void relieveOldestFirst(int[] held, int[] relieved, int quantity) {
    int left = quantity;
    for (int i = 0; i < held.length && left > 0; i++) {
      relieved[i] = Math.min(left, held[i]);
      held[i] -= relieved[i];
      left -= relieved[i];
    }
    if (left > 0) throw new IllegalStateException("Sale is larger than the holding");
  }

  /** 30/360 from the last coupon date; no generated date falls on the 31st. */
  private BigDecimal accruedInterest(String security, int units, LocalDate date) {
    Map<String, String> terms = bondTerms.get(security);
    LocalDate from = LocalDate.parse(terms.get("last_coupon_date"));
    int days = 360 * (date.getYear() - from.getYear()) + 30 * (date.getMonthValue() - from.getMonthValue())
        + date.getDayOfMonth() - from.getDayOfMonth();
    return BigDecimal.valueOf(units).multiply(new BigDecimal(terms.get("notional_per_unit")))
        .multiply(new BigDecimal(terms.get("coupon"))).multiply(BigDecimal.valueOf(days))
        .divide(BigDecimal.valueOf(360), 2, RoundingMode.HALF_EVEN);
  }

  private static Map<String, String> record(
      CleanPosition p, LocalDate date, String type, String key, String security, Map<String, String> values) {
    Map<String, String> row = new LinkedHashMap<>();
    row.put("fund_id", p.fund());
    row.put("case_id", "CLEAN");
    row.put("as_of_date", date.toString());
    row.put("phase", "BASE");
    row.put("record_type", type);
    row.put("record_key", key);
    row.put("corrects_key", "");
    row.put("account_id", "BK-F" + p.number());
    row.put("security_id", security);
    row.put("currency", p.currency());
    row.putAll(values);
    return row;
  }

  private static Map<String, String> cleanMatch(
      CleanPosition p, LocalDate date, String type, String internalId, String externalId) {
    Map<String, String> row = new HashMap<>();
    row.put("fund_id", p.fund());
    row.put("as_of_date", date.toString());
    row.put("stage", "BASE");
    row.put("recon_type", type);
    row.put("case_id", "CLEAN");
    row.put("outcome", "MATCH");
    row.put("pass", "1");
    row.put("internal_ids", internalId);
    row.put("external_ids", externalId);
    return row;
  }

  // Truth

  /** Lot ids stay as they are; record keys become the message ids of this seed, in ascending order. */
  private static Map<String, String> withMessageIds(long seed, Map<String, String> expected) {
    Map<String, String> row = new HashMap<>(expected);
    if ("R4".equals(row.get("recon_type")))
      for (String column : List.of("internal_ids", "external_ids"))
        if (!row.get(column).isEmpty())
          row.put(column, Arrays.stream(row.get(column).split("\\|")).map(key -> id(seed, key)).sorted()
              .collect(Collectors.joining("|")));
    return row;
  }

  /** The late stage repeats the day's rows, except for the cases that the late correction changes. */
  private static void addLateStage(List<Map<String, String>> truth) {
    Set<String> corrected = truth.stream().filter(row -> "LATE".equals(row.get("stage")))
        .map(row -> row.get("case_id")).collect(Collectors.toSet());
    List<Map<String, String>> unchanged = new ArrayList<>();
    for (Map<String, String> row : truth) {
      if (!"BASE".equals(row.get("stage")) || !LATE_FUND.equals(row.get("fund_id"))
          || !LATE_DATE.toString().equals(row.get("as_of_date")) || corrected.contains(row.get("case_id")))
        continue;
      Map<String, String> copy = new HashMap<>(row);
      copy.put("stage", "LATE");
      unchanged.add(copy);
    }
    truth.addAll(unchanged);
  }

  private List<String> episodes(List<Map<String, String>> truth) {
    Map<String, Map<LocalDate, String>> overdueByKey = new TreeMap<>();
    for (Map<String, String> row : truth)
      if ("BASE".equals(row.get("stage")) && "BREAK".equals(row.get("outcome")))
        overdueByKey.computeIfAbsent(
            row.get("fund_id") + "," + row.get("recon_type") + "," + row.get("break_key"), k -> new TreeMap<>())
            .put(LocalDate.parse(row.get("as_of_date")), row.get("overdue_timing"));
    List<String> lines = new ArrayList<>();
    lines.add("fund_id,recon_type,break_key,episode_no,first_seen,last_seen,resolved_on,status,age_at_D4,"
        + "age_bucket,overdue_timing");
    overdueByKey.forEach((key, overdue) -> {
      int number = 0;
      LocalDate first = null;
      LocalDate last = null;
      for (LocalDate date : DAYS) {
        if (overdue.containsKey(date)) {
          if (first == null) {
            first = date;
            number++;
          }
          last = date;
        } else if (first != null) {
          lines.add(key + "," + number + "," + first + "," + last + "," + date + ",RESOLVED,,,");
          first = null;
        }
      }
      if (first != null) {
        long age = calendar.businessDaysBetween(first, DAYS.getLast());
        lines.add(key + "," + number + "," + first + "," + last + ",,OPEN," + age + ","
            + (age <= 1 ? "0-1" : "2-5") + "," + overdue.get(last));
      }
    });
    return lines;
  }

  // Messages

  private record Phase(List<String> records, List<String> manifests, List<String> plan) {}

  private Phase encode(long seed, String phase, List<Map<String, String>> rows) {
    Map<String, List<Map<String, String>>> batches = new TreeMap<>();
    for (Map<String, String> row : rows)
      if (phase.equals(row.get("phase")))
        batches.computeIfAbsent(
            row.get("fund_id") + "|" + row.get("as_of_date") + "|" + source(row.get("record_type")),
            k -> new ArrayList<>()).add(row);
    List<String> records = new ArrayList<>();
    List<String> manifests = new ArrayList<>();
    List<String> plan = new ArrayList<>();
    batches.forEach((name, batch) -> {
      String[] scope = name.split("\\|");
      String batchId = id(seed, phase + "|" + name);
      List<MessageDigestRow> digests = new ArrayList<>();
      for (Map<String, String> row : batch) {
        String messageId = id(seed, row.get("record_key"));
        Map<String, Object> payload = payload(row);
        Map<String, Object> message = envelope(scope, batchId);
        message.put("message_id", messageId);
        message.put("record_type", row.get("record_type"));
        message.put("payload", payload);
        if (!row.get("corrects_key").isEmpty()) {
          message.put("action", "REPLACE");
          message.put("corrects", id(seed, row.get("corrects_key")));
        }
        records.add(json(message));
        digests.add(new MessageDigestRow(messageId, ContentHash.payload(json(payload))));
        plan.add(planLine(phase, plan.size() + 1, SimulatorApplication.topic(scope[2]), scope, messageId));
      }
      Map<String, Object> manifest = envelope(scope, batchId);
      manifest.put("batch_seq", "BASE".equals(phase) ? 1 : 2);
      manifest.put("batch_kind", "BASE".equals(phase) ? "BASE" : "CORRECTION");
      manifest.put("record_count", batch.size());
      manifest.put("content_hash", ContentHash.batch(digests));
      manifests.add(json(manifest));
      plan.add(planLine(phase, plan.size() + 1, "recon.control.v1", scope, batchId));
    });
    records.sort(Comparator.comparing(raw -> ContentHash.sha256(seed + "|" + raw)));
    return new Phase(records, manifests, plan);
  }

  private static Map<String, Object> envelope(String[] scope, String batchId) {
    Map<String, Object> message = new TreeMap<>();
    message.put("schema_version", "INT_TRD".equals(scope[2]) ? 2 : 1);
    message.put("source_id", scope[2]);
    message.put("fund_id", scope[0]);
    message.put("as_of_date", scope[1]);
    message.put("batch_id", batchId);
    message.put("produced_at", SimulatorGenerator.produced(LocalDate.parse(scope[1])));
    return message;
  }

  private Map<String, Object> payload(Map<String, String> row) {
    Map<String, Object> payload = new TreeMap<>();
    row.forEach((name, value) -> {
      if (value.isEmpty() || NOT_IN_PAYLOAD.contains(name)) return;
      if (NUMBERS.contains(name)) payload.put(name, new BigDecimal(value));
      else payload.put(name, value);
    });
    if ("TRADE_ALLOCATION".equals(row.get("record_type"))) {
      LocalDate tradeDate = LocalDate.parse(row.get("as_of_date"));
      payload.put("trade_id", row.get("record_key"));
      payload.put("block_id", row.get("record_key"));
      payload.put("trade_date", tradeDate.toString());
      payload.put("settlement_date", calendar.nextBusinessDay(calendar.nextBusinessDay(tradeDate)).toString());
      payload.put("settlement_cash", new BigDecimal(row.get("quantity")).multiply(new BigDecimal(row.get("price")))
          .setScale(2, RoundingMode.HALF_EVEN));
    }
    return payload;
  }

  private static String planLine(String phase, int order, String topic, String[] scope, String id) {
    return phase + "," + order + "," + topic + "," + scope[0] + "|" + scope[1] + "," + id;
  }

  private static String source(String recordType) {
    return switch (recordType) {
      case "POSITION" -> "INT_POS";
      case "TRADE_ALLOCATION" -> "INT_TRD";
      case "IBOR_LOT", "IBOR_VALUATION" -> "INT_IBOR";
      case "ABOR_LOT", "ABOR_POSITION" -> "ABOR";
      default -> throw new IllegalArgumentException("Unknown record type " + recordType);
    };
  }

  private static BigDecimal cents(int amount) {
    return BigDecimal.valueOf(amount, 2);
  }

  private static String id(long seed, String key) {
    return UUID.nameUUIDFromBytes((seed + "|books|" + key).getBytes(StandardCharsets.UTF_8)).toString();
  }

  private static String json(Object value) {
    try {
      return JSON.writeValueAsString(value);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }
}
