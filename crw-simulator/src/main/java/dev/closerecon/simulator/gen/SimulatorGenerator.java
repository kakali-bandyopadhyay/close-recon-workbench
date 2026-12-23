package dev.closerecon.simulator.gen;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.dq.DqChecks;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.hash.ContentHash.MessageDigestRow;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.time.Instant;
import java.util.LinkedHashMap;

/** Pure deterministic feed generator; it has no clock, Kafka, or filesystem state. */
public final class SimulatorGenerator {
  public static final List<LocalDate> DAYS =
      List.of(
          LocalDate.parse("2026-12-23"),
          LocalDate.parse("2026-12-24"),
          LocalDate.parse("2026-12-28"),
          LocalDate.parse("2026-12-29"));
  public static final List<String> FUNDS = List.of("EQUITY_LS", "GLOBAL_MACRO", "CREDIT");
  private static final List<String> SOURCES =
      List.of("INT_POS", "INT_TRD", "INT_CASH", "CUST_A", "CUST_B", "PB_A", "PB_B");
  private static final Map<String, String> TOPICS =
      Map.of(
          "INT_POS",
          "recon.internal.positions.v1",
          "INT_TRD",
          "recon.internal.trades.v1",
          "INT_CASH",
          "recon.internal.cash.v1",
          "CUST_A",
          "recon.custodian.statements.v1",
          "CUST_B",
          "recon.custodian.statements.v1",
          "PB_A",
          "recon.pb.statements.v1",
          "PB_B",
          "recon.pb.statements.v1");
  private static final ObjectMapper JSON = new ObjectMapper();
  private final Path configDirectory;

  public SimulatorGenerator() {
    this(Path.of("config"));
  }

  public SimulatorGenerator(Path configDirectory) {
    this.configDirectory =
        java.util.Objects.requireNonNull(configDirectory, "configDirectory")
            .toAbsolutePath()
            .normalize();
  }

  public Scenario generate(long seed) {
    return generate(seed, SimConfig.defaults());
  }

  public Scenario generate(long seed, SimConfig config) {
    java.util.Objects.requireNonNull(config, "config");
    List<String> feeds = new ArrayList<>(),
        manifests = new ArrayList<>(),
        plan = new ArrayList<>(),
        corrections = new ArrayList<>(),
        correctionManifests = new ArrayList<>(),
        afterCutoff = new ArrayList<>(),
        afterCutoffManifests = new ArrayList<>(),
        late = new ArrayList<>(),
        lateManifests = new ArrayList<>();
    List<String> truth = new ArrayList<>(), runs = new ArrayList<>(), episodes = new ArrayList<>();
    truth.add(
        "fund_id,as_of_date,stage,recon_type,outcome,pass,reason_code,secondary,explained,internal_ids,external_ids,score,warning,signed_diff,break_key,label");
    runs.add("fund_id,as_of_date,recon_type,stage,expected_status,blocking_reason");
    episodes.add(
        "fund_id,recon_type,break_key,episode_no,first_seen,last_seen,resolved_on,status,age_at_D4,age_bucket");
    plan.add("phase,order,topic,key,message_id");
    long sequence = 0;
    for (String fund : FUNDS)
      for (LocalDate date : DAYS) {
        for (String source : SOURCES) {
          if (!required(fund, source)) continue;
          List<Map<String, Object>> payloads = payloads(seed, fund, date, source, config);
          if (config.injectionsEnabled()
              && fund.equals("EQUITY_LS")
              && date.equals(DAYS.get(1))
              && source.equals("INT_POS")) payloads.get(0).put("quantity", bd(999));
          boolean withheld =
              fund.equals("CREDIT") && date.equals(DAYS.get(2)) && source.equals("PB_B");
          String eventPhase = withheld ? "AFTER_CUTOFF" : "BASE";
          UUID batch = uuid(seed, "batch|" + fund + "|" + date + "|" + source);
          List<MessageDigestRow> digestRows = new ArrayList<>();
          List<String> batchFeeds = new ArrayList<>();
          for (int i = 0; i < payloads.size(); i++) {
            Map<String, Object> payload = payloads.get(i);
            UUID id = uuid(seed, "message|" + fund + "|" + date + "|" + source + "|" + i);
            Map<String, Object> msg = new TreeMap<>();
            msg.put("schema_version", 1);
            msg.put("message_id", id);
            msg.put("source_id", source);
            msg.put("record_type", recordType(source, payload));
            msg.put("fund_id", fund);
            msg.put("as_of_date", date.toString());
            msg.put("batch_id", batch);
            msg.put("produced_at", produced(date));
            msg.put("payload", payload);
            String line = json(msg);
            batchFeeds.add(line);
            digestRows.add(new MessageDigestRow(id.toString(), ContentHash.payload(json(payload))));
            plan.add(
                eventPhase
                    + ","
                    + (++sequence)
                    + ","
                    + TOPICS.get(source)
                    + ","
                    + fund
                    + "|"
                    + date
                    + ","
                    + id);
          }
          Map<String, Object> manifest = new TreeMap<>();
          manifest.put("schema_version", 1);
          manifest.put("batch_id", batch);
          manifest.put("source_id", source);
          manifest.put("fund_id", fund);
          manifest.put("as_of_date", date.toString());
          manifest.put("batch_seq", 1);
          manifest.put("batch_kind", "BASE");
          manifest.put("record_count", payloads.size());
          manifest.put("content_hash", ContentHash.batch(digestRows));
          manifest.put("produced_at", produced(date));
          String manifestLine = json(manifest);
          if (withheld) {
            afterCutoff.addAll(batchFeeds);
            afterCutoffManifests.add(manifestLine);
          } else {
            feeds.addAll(batchFeeds);
            manifests.add(manifestLine);
          }
          plan.add(
              eventPhase
                  + ","
                  + (++sequence)
                  + ",recon.control.v1,"
                  + fund
                  + "|"
                  + date
                  + ","
                  + batch);
        }
        for (String type : List.of("R1", "R2A", "R2B", "R3"))
          for (String stage : List.of("BASE", "FINAL")) {
            boolean blocked =
                fund.equals("CREDIT")
                    && date.equals(DAYS.get(2))
                    && (type.equals("R1") || type.equals("R3"));
            runs.add(
                fund
                    + ","
                    + date
                    + ","
                    + type
                    + ","
                    + stage
                    + ","
                    + (blocked ? "BLOCKED_INCOMPLETE,S-MISS" : "COMPLETE,"));
          }
      }
    // The output order is stable and shuffled by a seed-derived sort key rather than map iteration.
    addScenarios(seed, corrections, correctionManifests, late, lateManifests, plan, config);
    CatalogueInjections catalogue = null;
    if (config.injectionsEnabled()) {
      catalogue = new CatalogueInjections(seed, loadCalendar());
      catalogue.generate();
      for (String raw : catalogue.records())
        try {
          JsonNode n = JSON.readTree(raw);
          boolean withheld =
              n.path("fund_id").asText().equals("CREDIT")
                  && n.path("as_of_date").asText().equals(DAYS.get(2).toString())
                  && n.path("source_id").asText().equals("PB_B");
          (withheld ? afterCutoff : feeds).add(raw);
          plan.add(
              (withheld ? "AFTER_CUTOFF" : "BASE")
                  + ","
                  + (++sequence)
                  + ","
                  + TOPICS.get(n.path("source_id").asText())
                  + ","
                  + n.path("fund_id").asText()
                  + "|"
                  + n.path("as_of_date").asText()
                  + ","
                  + n.path("message_id").asText());
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      refreshManifest(feeds, manifests);
      refreshManifest(afterCutoff, afterCutoffManifests);
    }
    feeds.sort(Comparator.comparing(s -> ContentHash.sha256(seed + "|" + s)));
    manifests.sort(Comparator.comparing(s -> ContentHash.sha256(seed + "|manifest|" + s)));
    truth = buildGroundTruth(seed, feeds, corrections, correctionManifests, catalogue);
    if (catalogue != null) episodes = buildEpisodeRows(truth);
    return new Scenario(
        seed,
        feeds,
        manifests,
        truth,
        runs,
        episodes,
        plan,
        corrections,
        correctionManifests,
        afterCutoff,
        afterCutoffManifests,
        late,
        lateManifests);
  }

  private BusinessCalendar loadCalendar() {
    Path holidays = configDirectory.resolve("holidays.yml");
    try (var input = Files.newInputStream(holidays)) {
      return BusinessCalendar.fromYaml(input);
    } catch (IOException e) {
      throw new IllegalStateException("Unable to load business calendar from " + holidays, e);
    }
  }

  /**
   * Records eligible for a reconciliation's match inputs, with R2B restricted to cash movements.
   */
  public static List<String> matchingRows(
      Scenario scenario, String fund, LocalDate date, String type) {
    return matchingRows(scenario.records(), fund, date, type);
  }

  public static List<String> matchingRows(
      List<String> sourceRows, String fund, LocalDate date, String type) {
    List<String> rows = new ArrayList<>();
    for (String raw : sourceRows)
      try {
        JsonNode n = JSON.readTree(raw);
        if (!fund.equals(n.path("fund_id").asText())
            || !date.toString().equals(n.path("as_of_date").asText())) continue;
        String source = n.path("source_id").asText(), record = n.path("record_type").asText();
        boolean take =
            switch (type) {
              case "R1" ->
                  (source.equals("INT_POS") && record.equals("POSITION")
                      || !source.startsWith("INT_") && record.equals("HOLDING"));
              case "R2A" ->
                  (source.equals("INT_CASH") || source.startsWith("CUST_"))
                      && record.equals("CASH_BALANCE");
              case "R2B" ->
                  (source.equals("INT_CASH") || source.startsWith("CUST_"))
                      && record.equals("CASH_MOVEMENT");
              case "R3" ->
                  (source.equals("INT_TRD") && record.equals("TRADE_ALLOCATION")
                      || source.startsWith("PB_") && record.equals("TRADE_CONFIRM"));
              default -> throw new IllegalArgumentException("Unknown recon type " + type);
            };
        if (take) rows.add(raw);
      } catch (JsonProcessingException e) {
        throw new IllegalStateException(e);
      }
    return List.copyOf(rows);
  }

  private static List<String> buildGroundTruth(
      long seed,
      List<String> base,
      List<String> corrections,
      List<String> correctionManifests,
      CatalogueInjections catalogue) {
    List<String> out = new ArrayList<>();
    out.add(
        "fund_id,as_of_date,stage,recon_type,outcome,pass,reason_code,secondary,explained,internal_ids,external_ids,score,warning,signed_diff,break_key,label");
    Set<String> catalogueIds =
        catalogue == null ? Set.of() : new java.util.HashSet<>(catalogue.ids());
    Map<String, Integer> batchSeq = new java.util.HashMap<>();
    for (String raw : correctionManifests)
      try {
        JsonNode n = JSON.readTree(raw);
        batchSeq.put(n.path("batch_id").asText(), n.path("batch_seq").asInt());
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    for (String fund : FUNDS)
      for (LocalDate date : DAYS)
        for (String stage : List.of("BASE", "FINAL")) {
          List<String> stageRows =
              base.stream()
                  .filter(raw -> belongs(raw, fund, date))
                  .filter(
                      raw -> {
                        try {
                          return !catalogueIds.contains(
                              JSON.readTree(raw).path("message_id").asText());
                        } catch (Exception e) {
                          throw new IllegalStateException(e);
                        }
                      })
                  .toList();
          if (stage.equals("FINAL"))
            stageRows = applyCorrections(seed, stageRows, corrections, batchSeq, fund, date);
          for (String type : List.of("R1", "R2A", "R2B", "R3")) {
            List<String> eligible = matchingRows(stageRows, fund, date, type);
            out.addAll(outcomes(fund, date, stage, type, eligible));
          }
        }
    if (catalogue != null)
      for (String raw : catalogue.groundTruth()) {
        String[] c = raw.split(",", -1);
        out.add(raw);
        c[2] = "FINAL";
        out.add(String.join(",", c));
      }
    return out;
  }

  private static void refreshManifest(List<String> records, List<String> manifests) {
    Map<String, List<MessageDigestRow>> rows = new java.util.HashMap<>();
    for (String raw : records)
      try {
        JsonNode n = JSON.readTree(raw);
        String batch = n.path("batch_id").asText();
        rows.computeIfAbsent(batch, k -> new ArrayList<>())
            .add(
                new MessageDigestRow(
                    n.path("message_id").asText(),
                    ContentHash.payload(n.path("payload").toString())));
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    for (int i = 0; i < manifests.size(); i++)
      try {
        JsonNode old = JSON.readTree(manifests.get(i));
        List<MessageDigestRow> batch = rows.getOrDefault(old.path("batch_id").asText(), List.of());
        Map<String, Object> updated = JSON.convertValue(old, Map.class);
        updated.put("record_count", batch.size());
        updated.put("content_hash", ContentHash.batch(batch));
        manifests.set(i, JSON.writeValueAsString(updated));
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
  }

  private static List<String> buildEpisodeRows(List<String> groundTruth) {
    Map<String, Map<LocalDate, Boolean>> breaks = new TreeMap<>();
    for (String raw : groundTruth.stream().skip(1).toList()) {
      String[] c = raw.split(",", -1);
      if (c[2].equals("FINAL") && c[4].equals("BREAK") && !c[14].isBlank())
        breaks
            .computeIfAbsent(c[0] + "|" + c[3] + "|" + c[14], k -> new TreeMap<>())
            .put(LocalDate.parse(c[1]), true);
    }
    List<String> out = new ArrayList<>();
    out.add(
        "fund_id,recon_type,break_key,episode_no,first_seen,last_seen,resolved_on,status,age_at_D4,age_bucket");
    for (var entry : breaks.entrySet()) {
      String[] parts = entry.getKey().split("\\|", 3);
      String fund = parts[0], type = parts[1], key = parts[2];
      LocalDate first = null, last = null;
      int ep = 0;
      for (LocalDate date : DAYS) {
        boolean blocked =
            fund.equals("CREDIT")
                && date.equals(DAYS.get(2))
                && (type.equals("R1") || type.equals("R3"));
        if (blocked) continue;
        if (entry.getValue().containsKey(date)) {
          if (first == null) {
            first = date;
            ep++;
          }
          last = date;
        } else if (first != null) {
          out.add(episodeRow(fund, type, key, ep, first, last, date, "RESOLVED", "", ""));
          first = null;
          last = null;
        }
      }
      if (first != null) {
        int age = businessDays(first, DAYS.get(3));
        out.add(
            episodeRow(
                fund,
                type,
                key,
                ep,
                first,
                last,
                null,
                "OPEN",
                Integer.toString(age),
                ageBucket(age)));
      }
    }
    return List.copyOf(out);
  }

  private static String episodeRow(
      String f,
      String t,
      String k,
      int n,
      LocalDate first,
      LocalDate last,
      LocalDate resolved,
      String status,
      String age,
      String bucket) {
    return String.join(
        ",",
        List.of(
            f,
            t,
            k,
            Integer.toString(n),
            first.toString(),
            last.toString(),
            resolved == null ? "" : resolved.toString(),
            status,
            age,
            bucket));
  }

  private static int businessDays(LocalDate first, LocalDate end) {
    int count = 0;
    for (LocalDate d = first.plusDays(1); !d.isAfter(end); d = d.plusDays(1))
      if (d.getDayOfWeek().getValue() < 6 && !d.equals(LocalDate.parse("2026-12-25"))) count++;
    return count;
  }

  private static String ageBucket(int n) {
    if (n <= 1) return "0-1";
    if (n <= 5) return "2-5";
    if (n <= 10) return "6-10";
    if (n <= 30) return "11-30";
    return ">30";
  }

  private static boolean belongs(String raw, String fund, LocalDate date) {
    try {
      JsonNode n = JSON.readTree(raw);
      return fund.equals(n.path("fund_id").asText())
          && date.toString().equals(n.path("as_of_date").asText());
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static List<String> applyCorrections(
      long seed,
      List<String> base,
      List<String> corrections,
      Map<String, Integer> seq,
      String fund,
      LocalDate date) {
    Map<String, String> active = new TreeMap<>();
    for (String raw : base)
      try {
        JsonNode n = JSON.readTree(raw);
        active.put(n.path("message_id").asText(), raw);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    List<String> applicable =
        corrections.stream()
            .filter(raw -> belongs(raw, fund, date))
            .sorted(
                Comparator.comparingInt(
                    raw -> {
                      try {
                        return seq.getOrDefault(JSON.readTree(raw).path("batch_id").asText(), 1);
                      } catch (Exception e) {
                        throw new IllegalStateException(e);
                      }
                    }))
            .toList();
    for (String raw : applicable)
      try {
        JsonNode n = JSON.readTree(raw);
        String action = n.path("action").asText();
        if (!n.path("corrects").isNull()) active.remove(n.path("corrects").asText());
        if (!action.equals("CANCEL")) active.put(n.path("message_id").asText(), raw);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    return List.copyOf(active.values());
  }

  private static List<String> outcomes(
      String fund, LocalDate date, String stage, String type, List<String> rawRows) {
    List<JsonNode> internal = new ArrayList<>(), external = new ArrayList<>();
    for (String raw : rawRows)
      try {
        JsonNode n = JSON.readTree(raw);
        String source = n.path("source_id").asText();
        if (source.startsWith("INT_")) internal.add(n);
        else external.add(n);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    Comparator<JsonNode> byId = Comparator.comparing(n -> n.path("message_id").asText());
    internal.sort(byId);
    external.sort(byId);
    Map<String, List<JsonNode>> extByKey = new TreeMap<>();
    for (JsonNode e : external)
      extByKey.computeIfAbsent(bucket(type, e), k -> new ArrayList<>()).add(e);
    Set<String> consumed = new java.util.HashSet<>();
    List<String> rows = new ArrayList<>();
    for (JsonNode i : internal) {
      List<JsonNode> candidates = extByKey.getOrDefault(bucket(type, i), List.of());
      JsonNode e =
          candidates.stream()
              .filter(x -> !consumed.contains(x.path("message_id").asText()))
              .findFirst()
              .orElse(null);
      if (e == null) {
        rows.add(
            breakRow(
                fund,
                date,
                stage,
                type,
                "MISSING_EXTERNAL",
                List.of(i),
                List.of(),
                null,
                labelFor(fund, date, stage, type, i, null)));
        continue;
      }
      consumed.add(e.path("message_id").asText());
      String reason = mismatch(type, i, e);
      if (reason == null) {
        String warning = type.equals("R1") && priceWarning(i, e) ? "PRICE_WARNING" : "";
        rows.add(matchRow(fund, date, stage, type, i, e, warning));
      } else {
        BigDecimal diff = difference(type, i, e);
        rows.add(
            breakRow(
                fund,
                date,
                stage,
                type,
                reason,
                List.of(i),
                List.of(e),
                diff,
                labelFor(fund, date, stage, type, i, e)));
      }
    }
    for (JsonNode e : external)
      if (!consumed.contains(e.path("message_id").asText()))
        rows.add(
            breakRow(
                fund,
                date,
                stage,
                type,
                "MISSING_INTERNAL",
                List.of(),
                List.of(e),
                null,
                labelFor(fund, date, stage, type, null, e)));
    rows.sort(Comparator.comparing(s -> s.split(",", -1)[9] + s.split(",", -1)[10]));
    return rows;
  }

  private static String bucket(String type, JsonNode n) {
    JsonNode p = n.path("payload");
    return switch (type) {
      case "R1" -> p.path("account_id").asText() + "|" + p.path("security_id").asText();
      case "R2A" ->
          p.has("movement_id")
              ? "M|" + p.path("account_id").asText() + "|" + p.path("movement_id").asText()
              : "B|" + p.path("account_id").asText();
      case "R2B" ->
          p.path("account_id").asText()
              + "|"
              + p.path("reference").asText()
              + "|"
              + p.path("movement_type").asText();
      case "R3" -> p.path("account_id").asText() + "|" + p.path("trade_id").asText();
      default -> throw new IllegalArgumentException(type);
    };
  }

  private static String mismatch(String type, JsonNode i, JsonNode e) {
    JsonNode a = i.path("payload"), b = e.path("payload");
    if (!a.path("currency").asText().equals(b.path("currency").asText())) return "CCY_MISMATCH";
    if (type.equals("R1") && !decimalEqual(a, "quantity", b, "quantity")) return "QTY_DIFF";
    if (type.equals("R2A")
        && a.has("closing_balance")
        && !decimalEqual(a, "closing_balance", b, "closing_balance")) return "BALANCE_DIFF";
    if (type.equals("R2A")
        && a.has("signed_amount")
        && !decimalEqual(a, "signed_amount", b, "signed_amount")) return "AMOUNT_DIFF";
    if (type.equals("R2B") && !decimalEqual(a, "signed_amount", b, "signed_amount"))
      return "AMOUNT_DIFF";
    if (type.equals("R3") && !decimalEqual(a, "quantity", b, "quantity")) return "QTY_DIFF";
    if (type.equals("R3") && !decimalEqual(a, "price", b, "price")) return "PRICE_DIFF";
    if (type.equals("R3") && !decimalEqual(a, "settlement_cash", b, "settlement_cash"))
      return "AMOUNT_DIFF";
    return null;
  }

  private static boolean decimalEqual(JsonNode a, String x, JsonNode b, String y) {
    return a.has(x) && b.has(y) && a.get(x).decimalValue().compareTo(b.get(y).decimalValue()) == 0;
  }

  private static BigDecimal difference(String type, JsonNode i, JsonNode e) {
    JsonNode a = i.path("payload"), b = e.path("payload");
    String field =
        type.equals("R1")
            ? "quantity"
            : type.equals("R2A")
                ? (a.has("closing_balance") ? "closing_balance" : "signed_amount")
                : type.equals("R2B")
                    ? "signed_amount"
                    : a.has("settlement_cash") ? "settlement_cash" : "quantity";
    return a.path(field)
        .decimalValue()
        .subtract(b.path(field).decimalValue())
        .setScale(2, java.math.RoundingMode.HALF_UP);
  }

  private static boolean priceWarning(JsonNode i, JsonNode e) {
    JsonNode a = i.path("payload"), b = e.path("payload");
    if (!a.has("price") || !b.has("price") || a.path("price").decimalValue().signum() == 0)
      return false;
    return a.path("price")
            .decimalValue()
            .subtract(b.path("price").decimalValue())
            .abs()
            .multiply(BigDecimal.valueOf(10000))
            .divide(a.path("price").decimalValue().abs(), java.math.MathContext.DECIMAL128)
            .compareTo(BigDecimal.valueOf(5))
        > 0;
  }

  private static String matchRow(
      String fund,
      LocalDate date,
      String stage,
      String type,
      JsonNode i,
      JsonNode e,
      String warning) {
    return csvRow(
        fund,
        date,
        stage,
        type,
        "MATCH",
        "1",
        "",
        "",
        "",
        i.path("message_id").asText(),
        e.path("message_id").asText(),
        "",
        warning,
        "",
        "",
        "");
  }

  private static String breakRow(
      String fund,
      LocalDate date,
      String stage,
      String type,
      String reason,
      List<JsonNode> is,
      List<JsonNode> es,
      BigDecimal diff,
      String label) {
    String account =
        !is.isEmpty()
            ? is.get(0).path("payload").path("account_id").asText()
            : es.get(0).path("payload").path("account_id").asText();
    String ref = securityOrRef(type, is, es);
    String family =
        reason.startsWith("MISSING_") ? "MISSING" : reason.contains("DIFF") ? "DIFF" : "MISSING";
    String key =
        ContentHash.sha256(keyType(type) + "|" + fund + "|" + account + "|" + ref + "|" + family);
    if (diff == null && reason.startsWith("MISSING_")) {
      JsonNode p = (reason.equals("MISSING_EXTERNAL") ? is : es).get(0).path("payload");
      String field =
          switch (type) {
            case "R1" -> "quantity";
            case "R3" -> "settlement_cash";
            case "R2B" -> "signed_amount";
            case "R2A" -> "closing_balance";
            default -> throw new IllegalArgumentException(type);
          };
      diff = p.path(field).decimalValue();
      if (reason.equals("MISSING_INTERNAL")) diff = diff.negate();
    }
    return csvRow(
        fund,
        date,
        stage,
        type,
        "BREAK",
        "2b",
        reason,
        "",
        "",
        ids(is),
        ids(es),
        "",
        "",
        diff == null ? "" : diff.setScale(2, java.math.RoundingMode.HALF_UP).toPlainString(),
        key,
        label);
  }

  private static String securityOrRef(String type, List<JsonNode> is, List<JsonNode> es) {
    JsonNode n = !is.isEmpty() ? is.get(0) : es.get(0), p = n.path("payload");
    return switch (type) {
      case "R1" -> p.path("security_id").asText();
      case "R3" ->
          p.path("security_id").asText()
              + "|"
              + p.path("side").asText()
              + "|"
              + p.path("trade_date").asText();
      case "R2B" -> p.path("reference").asText();
      case "R2A" -> p.path("currency").asText();
      default -> "";
    };
  }

  private static String keyType(String type) {
    return switch (type) {
      case "R2A" -> "R2a";
      case "R2B" -> "R2b";
      default -> type;
    };
  }

  private static String ids(List<JsonNode> nodes) {
    return nodes.stream()
        .map(n -> n.path("message_id").asText())
        .sorted()
        .collect(java.util.stream.Collectors.joining("|"));
  }

  private static String labelFor(
      String fund, LocalDate date, String stage, String type, JsonNode i, JsonNode e) {
    if (fund.equals("EQUITY_LS")
        && date.equals(DAYS.get(1))
        && stage.equals("BASE")
        && type.equals("R1")
        && i != null
        && i.path("payload").path("account_id").asText().equals("EQ-24-SEC-0")
        && "QTY_DIFF".equals(mismatch(type, i, e))) return "INJ-EQUITY_LS-D2-01";
    if (fund.equals("CREDIT")
        && date.equals(DAYS.get(2))
        && (type.equals("R1") || type.equals("R3"))
        && "MISSING_EXTERNAL".equals(i == null ? "" : e == null ? "MISSING_EXTERNAL" : ""))
      return "S-MISS";
    return "";
  }

  private static String csvRow(
      String fund,
      LocalDate date,
      String stage,
      String type,
      String outcome,
      String pass,
      String reason,
      String secondary,
      String explained,
      String internal,
      String external,
      String score,
      String warning,
      String diff,
      String breakKey,
      String label) {
    return String.join(
        ",",
        List.of(
            fund,
            date.toString(),
            stage,
            type,
            outcome,
            pass,
            reason,
            secondary,
            explained,
            internal,
            external,
            score,
            warning,
            diff,
            breakKey,
            label));
  }

  private static boolean required(String fund, String source) {
    return switch (source) {
      case "INT_POS" -> true;
      case "INT_TRD" -> true;
      case "INT_CASH" -> true;
      case "CUST_A" -> !fund.equals("GLOBAL_MACRO");
      case "CUST_B" -> fund.equals("GLOBAL_MACRO");
      case "PB_A" -> fund.equals("EQUITY_LS");
      case "PB_B" -> !fund.equals("EQUITY_LS");
      default -> false;
    };
  }

  private static List<Map<String, Object>> payloads(
      long seed, String fund, LocalDate d, String src, SimConfig config) {
    List<Map<String, Object>> out = new ArrayList<>();
    String tag = fund.substring(0, 2) + "-" + d.getDayOfMonth();
    if (src.equals("INT_POS") || src.equals(custodianFor(fund)) || src.equals(pbFor(fund))) {
      for (int i = 0; i < config.positionsPerSide(); i++) {
        int account = i % 20;
        if (!src.equals("INT_POS") && !positionOwner(fund, account).equals(src)) continue;
        Map<String, Object> p = new TreeMap<>();
        p.put("account_id", tag + "-SEC-" + account);
        p.put("security_id", isin(i + 1));
        p.put("currency", "USD");
        p.put("quantity", bd(100 + i));
        p.put("price", bd(10 + i + (d.getDayOfMonth() % 3)));
        if (!src.startsWith("INT_"))
          p.put("external_security_id", xrefPrefix(src) + String.format("%04d", i + 1));
        out.add(p);
      }
    }
    if (src.equals("INT_TRD") || src.equals(pbFor(fund))) {
      for (int i = 0; i < config.tradeAllocationsPerSide(); i++) {
        Map<String, Object> p = new TreeMap<>();
        p.put("account_id", tag + "-CASH-" + (i % config.cashBalancesPerSide()));
        p.put("security_id", isin(i + 1));
        p.put("currency", "USD");
        p.put("trade_id", "TR-" + fund + "-" + d.getDayOfMonth() + "-" + i);
        p.put("block_id", "BL-" + i);
        p.put("side", i % 2 == 0 ? "BUY" : "SELL");
        p.put("trade_date", d.toString());
        p.put("settlement_date", d.toString());
        p.put("quantity", bd(10 + i));
        p.put("price", bd(20 + i));
        p.put("settlement_cash", bd((i + 1) * 10));
        if (!src.startsWith("INT_"))
          p.put("external_security_id", xrefPrefix(src) + String.format("%04d", i + 1));
        out.add(p);
      }
    }
    if (src.equals("INT_CASH") || src.equals(custodianFor(fund))) {
      for (int i = 0; i < config.cashMovementsPerSide(); i++) {
        Map<String, Object> p = new TreeMap<>();
        int account = i % config.cashBalancesPerSide();
        p.put("account_id", tag + "-CASH-" + account);
        p.put("currency", "USD");
        p.put("movement_id", "MV-" + d.getDayOfMonth() + "-" + i);
        p.put("value_date", d.toString());
        BigDecimal amount = bd((i + 1) * 10);
        p.put("signed_amount", amount);
        p.put("movement_type", "TRADE_SETTLEMENT");
        p.put("reference", "TR-REF-" + i);
        out.add(p);
      }
      for (int i = 0; i < config.cashBalancesPerSide(); i++) {
        Map<String, Object> p = new TreeMap<>();
        p.put("account_id", tag + "-CASH-" + i);
        p.put("currency", "USD");
        p.put("opening_balance", bd(i * 1000));
        p.put("closing_balance", bd(i * 1000 + sumForAccount(i, config.cashMovementsPerSide())));
        out.add(p);
      }
    }
    return out;
  }

  private static int sumForAccount(int account, int movements) {
    int total = 0;
    for (int i = 0; i < movements; i++) if (i % 20 == account) total += (i + 1) * 10;
    return total;
  }

  private static String custodianFor(String f) {
    return f.equals("GLOBAL_MACRO") ? "CUST_B" : "CUST_A";
  }

  private static String pbFor(String f) {
    return f.equals("EQUITY_LS") ? "PB_A" : "PB_B";
  }

  private static String positionOwner(String fund, int account) {
    return account % 2 == 0 ? custodianFor(fund) : pbFor(fund);
  }

  private static String recordType(String src, Map<String, Object> p) {
    if (p.containsKey("security_id"))
      return src.equals("INT_POS")
          ? "POSITION"
          : src.startsWith("CUST_")
              ? "HOLDING"
              : p.containsKey("trade_id")
                  ? (src.startsWith("PB_") ? "TRADE_CONFIRM" : "TRADE_ALLOCATION")
                  : "HOLDING";
    if (p.containsKey("movement_id")) return "CASH_MOVEMENT";
    return "CASH_BALANCE";
  }

  private static void addScenarios(
      long seed,
      List<String> corr,
      List<String> corrMan,
      List<String> late,
      List<String> lateMan,
      List<String> plan,
      SimConfig config) {
    LocalDate d2 = DAYS.get(1);
    String f = "EQUITY_LS";
    String source = "INT_POS";
    UUID baseX = uuid(seed, "message|EQUITY_LS|" + d2 + "|INT_POS|0"),
        baseY = uuid(seed, "message|EQUITY_LS|" + d2 + "|INT_POS|1");
    UUID b2 = uuid(seed, "batch|S-COR|2"),
        b3 = uuid(seed, "batch|S-COR|3"),
        x1 = uuid(seed, "message|S-COR|X1"),
        x2 = uuid(seed, "message|S-COR|X2"),
        z = uuid(seed, "message|S-COR|Z");
    Map<String, Object> corrected = new TreeMap<>();
    corrected.put("account_id", "EQ-24-SEC-0");
    corrected.put("security_id", isin(1));
    corrected.put("currency", "USD");
    corrected.put("quantity", bd(100));
    corrected.put("price", bd(10 + 24 % 3));
    corrected.put("external_security_id", "CA-0001");
    Map<String, Object> add = new TreeMap<>(corrected);
    add.put("account_id", "EQ-24-S-COR");
    add.put("security_id", isin(1500));
    add.put("external_security_id", "CA-1500");
    Map<String, Object> third = new TreeMap<>(corrected);
    corr.add(correctionFeed(seed, f, d2, source, "POSITION", b3, x2, x1, "REPLACE", third));
    corr.add(correctionFeed(seed, f, d2, source, "POSITION", b2, x1, baseX, "REPLACE", corrected));
    corr.add(
        correctionFeed(
            seed,
            f,
            d2,
            source,
            "POSITION",
            b2,
            uuid(seed, "message|S-COR|CANCEL-Y"),
            baseY,
            "CANCEL",
            null));
    corr.add(correctionFeed(seed, f, d2, source, "POSITION", b2, z, null, "ADD", add));
    corrMan.add(manifest(b3, source, f, d2, 3, 1, List.of(corr.get(0)), seed));
    corrMan.add(manifest(b2, source, f, d2, 2, 3, corr.subList(1, 4), seed));
    plan.add("CORRECTIONS,1," + TOPICS.get(source) + "," + f + "|" + d2 + "," + x2);
    plan.add("CORRECTIONS,2,recon.control.v1," + f + "|" + d2 + "," + b3);
    plan.add("CORRECTIONS,3," + TOPICS.get(source) + "," + f + "|" + d2 + "," + x1);
    plan.add(
        "CORRECTIONS,4,"
            + TOPICS.get(source)
            + ","
            + f
            + "|"
            + d2
            + ","
            + uuid(seed, "message|S-COR|CANCEL-Y"));
    plan.add("CORRECTIONS,5," + TOPICS.get(source) + "," + f + "|" + d2 + "," + z);
    plan.add("CORRECTIONS,6,recon.control.v1," + f + "|" + d2 + "," + b2);

    LocalDate lateDate = DAYS.get(0);
    String lateFund = "GLOBAL_MACRO", lateSource = "CUST_B";
    UUID lateBatch = uuid(seed, "batch|S-LATE");
    Map<String, Object> p = new TreeMap<>();
    p.put("account_id", "GM-23-CASH-0");
    p.put("currency", "USD");
    p.put("movement_id", "LATE-ADD");
    p.put("value_date", lateDate.toString());
    p.put("signed_amount", bd(1));
    p.put("movement_type", "FEE");
    p.put("reference", "LATE-REF");
    String lateLine =
        correctionFeed(
            seed,
            lateFund,
            lateDate,
            lateSource,
            "CASH_MOVEMENT",
            lateBatch,
            uuid(seed, "message|S-LATE|ADD"),
            null,
            "ADD",
            p);
    late.add(lateLine);
    lateMan.add(manifest(lateBatch, lateSource, lateFund, lateDate, 2, 1, List.of(lateLine), seed));
    plan.add(
        "LATE,1,"
            + TOPICS.get(lateSource)
            + ","
            + lateFund
            + "|"
            + lateDate
            + ","
            + uuid(seed, "message|S-LATE|ADD"));
    plan.add("LATE,2,recon.control.v1," + lateFund + "|" + lateDate + "," + lateBatch);
  }

  private static String correctionFeed(
      long seed,
      String fund,
      LocalDate date,
      String source,
      String type,
      UUID batch,
      UUID id,
      UUID corrects,
      String action,
      Map<String, Object> payload) {
    Map<String, Object> msg = new TreeMap<>();
    msg.put("schema_version", 1);
    msg.put("message_id", id);
    msg.put("source_id", source);
    msg.put("record_type", type);
    msg.put("fund_id", fund);
    msg.put("as_of_date", date.toString());
    msg.put("batch_id", batch);
    msg.put("action", action);
    msg.put("corrects", corrects);
    msg.put("produced_at", produced(date));
    if (payload != null) msg.put("payload", payload);
    return json(msg);
  }

  private static String manifest(
      UUID batch,
      String source,
      String fund,
      LocalDate date,
      int seq,
      int count,
      List<String> feeds,
      long seed) {
    List<MessageDigestRow> rows = new ArrayList<>();
    for (String raw : feeds)
      try {
        JsonNodeLike x = payloadAndId(raw);
        rows.add(new MessageDigestRow(x.id, ContentHash.payload(x.payload)));
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    Map<String, Object> m = new TreeMap<>();
    m.put("schema_version", 1);
    m.put("batch_id", batch);
    m.put("source_id", source);
    m.put("fund_id", fund);
    m.put("as_of_date", date.toString());
    m.put("batch_seq", seq);
    m.put("batch_kind", "CORRECTION");
    m.put("record_count", count);
    m.put("content_hash", ContentHash.batch(rows));
    m.put("produced_at", produced(date));
    return json(m);
  }

  private record JsonNodeLike(String id, String payload) {}

  private static JsonNodeLike payloadAndId(String json) {
    try {
      var n = JSON.readTree(json);
      return new JsonNodeLike(
          n.path("message_id").asText(), n.has("payload") ? n.path("payload").toString() : "{}");
    } catch (Exception e) {
      throw new IllegalArgumentException(e);
    }
  }

  static String produced(LocalDate d) {
    return d + "T21:00:00Z";
  }

  private static BigDecimal bd(int n) {
    return BigDecimal.valueOf(n).setScale(2);
  }

  private static UUID uuid(long seed, String key) {
    return UUID.nameUUIDFromBytes((seed + "|" + key).getBytes(StandardCharsets.UTF_8));
  }

  private static String json(Object x) {
    try {
      return JSON.writeValueAsString(x);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String isin(int value) {
    String prefix = "ZZ" + String.format("%09d", value);
    for (int d = 0; d < 10; d++) {
      String candidate = prefix + d;
      if (DqChecks.validIsin(candidate)) return candidate;
    }
    throw new IllegalStateException("No ISIN digit");
  }

  /** Append-only deterministic reference expansion. Existing bytes/rows are retained verbatim. */
  public static void writeReference(Path dir, long seed) throws IOException {
    Path securities = dir.resolve("securities.csv"),
        xref = dir.resolve("security_xref.csv"),
        fx = dir.resolve("fx_rates.csv"),
        terms = dir.resolve("security_terms.csv");
    List<String> sec = Files.readAllLines(securities),
        xr = Files.readAllLines(xref),
        rates = Files.readAllLines(fx);
    List<String> existing = sec.stream().skip(1).toList();
    java.util.Set<String> seedIds =
        existing.stream()
            .limit(10)
            .map(r -> r.split(",")[0])
            .collect(java.util.stream.Collectors.toSet());
    int next = existing.size() + 1;
    for (int n = 1; next <= 1500; n++) {
      String id = isin(n);
      if (existing.stream().anyMatch(s -> s.startsWith(id + ","))) continue;
      String ccy =
          switch ((n - 1) % 4) {
            case 0 -> "USD";
            case 1 -> "EUR";
            case 2 -> "GBP";
            default -> "JPY";
          };
      sec.add(id + ",EQUITY," + ccy);
      int ix = n;
      next++;
    }
    for (int n = 1501; n <= 1530; n++) {
      String id = isin(n);
      if (sec.stream().noneMatch(row -> row.startsWith(id + ","))) sec.add(id + ",BOND,USD");
    }
    List<String> stableXref = new ArrayList<>();
    stableXref.add(xr.get(0));
    for (String row : xr.stream().skip(1).toList())
      if (seedIds.contains(row.split(",")[2]) && !row.startsWith("ABOR,")) stableXref.add(row);
    for (String row : sec.stream().skip(1).toList()) {
      String id = row.split(",")[0];
      if (seedIds.contains(id)) continue;
      int number = Integer.parseInt(id.substring(2, 11));
      for (String source : List.of("CUST_A", "CUST_B", "PB_A", "PB_B"))
        stableXref.add(
            source + "," + xrefPrefix(source) + String.format("%04d", number) + "," + id);
    }
    for (String row : sec.stream().skip(1).toList()) {
      String id = row.split(",")[0];
      int number = Integer.parseInt(id.substring(2, 11));
      stableXref.add("ABOR,AB-" + String.format("%04d", number) + "," + id);
    }
    for (LocalDate date = LocalDate.parse("2026-12-21");
        !date.isAfter(LocalDate.parse("2026-12-31"));
        date = date.plusDays(1))
      for (String ccy : List.of("EUR", "GBP", "JPY")) {
        String prefix = date + "," + ccy + ",USD,";
        if (rates.stream().noneMatch(x -> x.startsWith(prefix)))
          rates.add(
              prefix
                  + switch (ccy) {
                    case "EUR" -> "1.1000000000";
                    case "GBP" -> "1.2500000000";
                    default -> "0.0067000000";
                  });
      }
    Files.write(securities, sec, StandardCharsets.UTF_8);
    Files.write(xref, stableXref, StandardCharsets.UTF_8);
    Files.write(fx, rates, StandardCharsets.UTF_8);
    List<String> termRows = new ArrayList<>();
    termRows.add("security_id,coupon,frequency,day_count,last_coupon_date,next_coupon_date,notional_per_unit");
    for (int n = 1501; n <= 1530; n++)
      termRows.add(isin(n) + ",0.05,2,30/360,2026-09-15,2027-03-15,1000");
    Files.write(terms, termRows, StandardCharsets.UTF_8);
  }

  private static String xrefPrefix(String source) {
    return switch (source) {
      case "CUST_A" -> "CA-";
      case "CUST_B" -> "CB-";
      case "PB_A" -> "PA-";
      case "PB_B" -> "PB-";
      default -> throw new IllegalArgumentException(source);
    };
  }
}
