package dev.closerecon.simulator.gen;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.hash.ContentHash;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import com.fasterxml.jackson.databind.JsonNode;
import dev.closerecon.core.hash.ContentHash.MessageDigestRow;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;

/** Concrete records and table-derived expected rows for the S5a matching catalogue. */
final class CatalogueInjections {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String EXPECTED_HEADER =
      "case_id,recon_type,outcome,pass,reason_code,secondary,explained,internal_ids,external_ids,score,warning,signed_diff";
  private static final Map<Integer, String> TEMPLATES =
      Map.ofEntries(
          Map.entry(1, "C02"),
          Map.entry(2, "C03"),
          Map.entry(3, "C04"),
          Map.entry(4, "C05"),
          Map.entry(5, "C06"),
          Map.entry(6, "C07"),
          Map.entry(7, "C08"),
          Map.entry(8, "C09"),
          Map.entry(9, "C11"),
          Map.entry(10, "C12"),
          Map.entry(11, "C13"),
          Map.entry(12, "C14"),
          Map.entry(15, "C15"),
          Map.entry(16, "C17"),
          Map.entry(17, "C18"),
          Map.entry(18, "C19"),
          Map.entry(19, "C20"),
          Map.entry(22, "C22"),
          Map.entry(23, "C23"),
          Map.entry(24, "C24"),
          Map.entry(25, "C25"),
          Map.entry(26, "C26"));
  private static final Set<String> FIELDS =
      Set.of("quantity", "price", "opening_balance", "closing_balance", "signed_amount");
  private final long seed;
  private final BusinessCalendar calendar;
  private final Map<String, List<String[]>> inputs = new HashMap<>();
  private final Map<String, List<String[]>> expected = new HashMap<>();
  private final List<String> ids = new ArrayList<>();
  private final List<String> records = new ArrayList<>();
  private final List<String> rows = new ArrayList<>();

  CatalogueInjections(long seed, BusinessCalendar calendar) {
    this.seed = seed;
    this.calendar = java.util.Objects.requireNonNull(calendar, "calendar");
    read("/catalogue/day1_input.csv", inputs);
    read("/catalogue/day1_expected.csv", expected);
  }

  List<String> records() {
    return List.copyOf(records);
  }

  List<String> ids() {
    return List.copyOf(ids);
  }

  List<String> groundTruth() {
    return List.copyOf(rows);
  }

  List<String> episodes() {
    Map<String, Map<LocalDate, Boolean>> roots = new TreeMap<>();
    for (String raw : rows) {
      String[] c = raw.split(",", -1);
      if (c[4].equals("BREAK") && !c[14].isBlank())
        roots
            .computeIfAbsent(c[0] + "|" + c[3] + "|" + c[14], k -> new TreeMap<>())
            .put(LocalDate.parse(c[1]), true);
    }
    List<String> out = new ArrayList<>();
    out.add(
        "fund_id,recon_type,break_key,episode_no,first_seen,last_seen,resolved_on,status,age_at_D4,age_bucket");
    for (var entry : roots.entrySet()) {
      String[] parts = entry.getKey().split("\\|", 3);
      String fund = parts[0], type = parts[1], key = parts[2];
      int episode = 0;
      LocalDate first = null, last = null;
      for (LocalDate date : SimulatorGenerator.DAYS) {
        boolean blocked =
            fund.equals("CREDIT")
                && date.equals(SimulatorGenerator.DAYS.get(2))
                && (type.equals("R1") || type.equals("R3"));
        if (blocked) continue;
        if (entry.getValue().containsKey(date)) {
          if (first == null) {
            first = date;
            episode++;
          }
          last = date;
        } else if (first != null) {
          out.add(episodeRow(fund, type, key, episode, first, last, date, "RESOLVED", "", ""));
          first = null;
          last = null;
        }
      }
      if (first != null) {
        int age = businessDays(first, SimulatorGenerator.DAYS.get(3));
        out.add(
            episodeRow(
                fund,
                type,
                key,
                episode,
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

  private static String ageBucket(int age) {
    if (age <= 1) return "0-1";
    if (age <= 5) return "2-5";
    if (age <= 10) return "6-10";
    if (age <= 30) return "11-30";
    return ">30";
  }

  void generate() {
    for (String fund : SimulatorGenerator.FUNDS)
      for (int day : new int[] {1, 3}) for (int item = 1; item <= 26; item++) add(fund, day, item);
    for (int item = 1; item <= 26; item++) add("EQUITY_LS", 2, item);
    addEpisodes();
  }

  private void add(String fund, int day, int item) {
    String template = TEMPLATES.get(item);
    String type = type(item);
    String label = "INJ-" + fund + "-D" + day + "-" + String.format("%02d", item);
    List<String[]> raw =
        template == null ? custom(item) : copyRows(inputs.getOrDefault(template, List.of()));
    if (item == 1)
      for (String[] r : raw)
        if (r[2].equals("INT")) r[13] = "1000";
        else if (r[2].equals("EXT")) r[13] = "1000.0005";
    if (item == 13) raw = cloneTemplate("C14");
    if (item == 14) {
      raw = cloneTemplate("C10");
      for (String[] r : raw) if (r[2].equals("EXT")) r[8] = "EUR";
    }
    if (item == 13) {
      raw = reverseBlock(raw);
    }
    if (item == 26) for (String[] r : raw) if (r[2].equals("EXT")) r[8] = "EUR";
    if (item == 24) for (String[] r : raw) if (r[19].isBlank()) r[19] = "100000";
    if (item == 25 || item == 26) for (String[] r : raw) r[19] = r[20];
    if (item == 20 || item == 21) raw = custom(item);
    shiftDates(raw, day);
    String account = account(fund, day, item);
    Map<String, String> recordIds = new HashMap<>();
    List<Record> made = new ArrayList<>();
    for (String[] r : raw) {
      String rid = uuid("catalog|" + fund + "|D" + day + "|" + item + "|" + r[4]).toString();
      String source =
          r[2].equals("INT")
              ? switch (type) {
                case "R1" -> "INT_POS";
                case "R3" -> "INT_TRD";
                default -> "INT_CASH";
              }
              : type.equals("R1") || type.equals("R3") ? pb(fund) : cust(fund);
      Map<String, Object> payload = payload(r, account, type, source, item, day);
      String recType = recordType(type, r[2], item);
      UUID batch =
          uuid("batch|" + fund + "|" + SimulatorGenerator.DAYS.get(day - 1) + "|" + source);
      Map<String, Object> envelope = new TreeMap<>();
      envelope.put("schema_version", 1);
      envelope.put("message_id", rid);
      envelope.put("source_id", source);
      envelope.put("record_type", recType);
      envelope.put("fund_id", fund);
      envelope.put("as_of_date", SimulatorGenerator.DAYS.get(day - 1).toString());
      envelope.put("batch_id", batch);
      envelope.put(
          "produced_at", SimulatorGenerator.produced(SimulatorGenerator.DAYS.get(day - 1)));
      envelope.put("payload", payload);
      String json = json(envelope);
      made.add(new Record(r[2], rid, source, batch.toString(), json, payload));
      recordIds.put(r[4], rid);
      records.add(json);
      ids.add(rid);
    }
    List<String[]> exp = expected.getOrDefault(template == null ? "" : template, List.of());
    if (item == 13) {
      exp =
          java.util.Collections.singletonList(
              new String[] {
                "C14", "R3", "MATCH", "3", "", "", "", "E-14", "I-14a|I-14b|I-14c", "", "", ""
              });
    }
    if (item == 14)
      exp =
          java.util.Collections.singletonList(
              new String[] {
                "C10", "R3", "BREAK", "4", "CCY_MISMATCH", "", "", "I-10", "E-10", "", "", ""
              });
    if (item == 20)
      exp =
          java.util.Collections.singletonList(
              new String[] {
                "C21", "R2b", "MATCH", "3", "", "", "", "I-21", "E-21a|E-21b", "", "", ""
              });
    if (item == 21)
      exp =
          java.util.Collections.singletonList(
              new String[] {
                "C21", "R2b", "BREAK", "4", "CCY_MISMATCH", "", "", "I-21", "E-21", "", "", ""
              });
    if (item == 26)
      exp =
          java.util.Collections.singletonList(
              new String[] {
                "C26", "R2a", "BREAK", "4", "CCY_MISMATCH", "", "", "I-26", "E-26", "", "", ""
              });
    if (item == 7 && recordIds.get("E-08b").compareTo(recordIds.get("E-08a")) < 0) {
      exp = copyRows(exp);
      for (String[] e : exp)
        if (e[2].equals("MATCH")) e[8] = "E-08b";
        else if (e[4].equals("DUPLICATE_EXTERNAL")) e[8] = "E-08a";
    }
    List<String> caseRows = new ArrayList<>();
    if (fund.equals("CREDIT") && day == 3 && (type.equals("R1") || type.equals("R3"))) {
      for (Record r : made)
        if (r.side.equals("INT")) {
          String ref = securityOrRef(type, List.of(r));
          BigDecimal signed = amount(type, made, r.id);
          caseRows.add(
              row(
                  fund,
                  day,
                  "BASE",
                  type,
                  "BREAK",
                  "2b",
                  "MISSING_EXTERNAL",
                  "",
                  "",
                  r.id,
                  "",
                  "",
                  "",
                  signed.setScale(2, java.math.RoundingMode.HALF_UP).toPlainString(),
                  breakKey(type, fund, account(fund, day, item), ref, "MISSING"),
                  "S-MISS"));
        }
    } else
      for (String[] e : exp) {
        String expectedRow = expectedRow(e, recordIds, made, fund, day, item, label);
        if (expectedRow != null) caseRows.add(expectedRow);
      }
    rows.addAll(caseRows);
  }

  private void shiftDates(List<String[]> rows, int day) {
    long offset =
        calendar.businessDaysBetween(
            SimulatorGenerator.DAYS.get(0), SimulatorGenerator.DAYS.get(day - 1));
    if (offset == 0) return;
    for (String[] row : rows)
      for (int column : new int[] {10, 11, 12})
        if (!row[column].isBlank()) {
          LocalDate shifted = LocalDate.parse(row[column]);
          for (long i = 0; i < offset; i++) shifted = calendar.nextBusinessDay(shifted);
          row[column] = shifted.toString();
        }
    // Preserve catalogue date pairs that cross a weekend or holiday on D1.
    for (int column : new int[] {10, 11, 12}) {
      String[] internal =
          rows.stream()
              .filter(row -> row[2].equals("INT") && !row[column].isBlank())
              .findFirst()
              .orElse(null);
      String[] external =
          rows.stream()
              .filter(row -> row[2].equals("EXT") && !row[column].isBlank())
              .findFirst()
              .orElse(null);
      if (internal == null || external == null) continue;
      LocalDate originalInternal = LocalDate.parse(internal[column]);
      LocalDate originalExternal = LocalDate.parse(external[column]);
      // The source rows have already been shifted, so recover the D1 pair by undoing the day
      // offset.
      LocalDate dayOneInternal = originalInternal;
      LocalDate dayOneExternal = originalExternal;
      for (long i = 0; i < offset; i++) {
        dayOneInternal = calendar.previousBusinessDay(dayOneInternal);
        dayOneExternal = calendar.previousBusinessDay(dayOneExternal);
      }
      LocalDate earlierDayOne =
          dayOneInternal.isBefore(dayOneExternal) ? dayOneInternal : dayOneExternal;
      LocalDate laterDayOne =
          dayOneInternal.isBefore(dayOneExternal) ? dayOneExternal : dayOneInternal;
      if (!containsNonBusinessDay(earlierDayOne, laterDayOne)) continue;
      LocalDate earlierNormallyShifted =
          dayOneInternal.isBefore(dayOneExternal) ? originalInternal : originalExternal;
      long businessGap = calendar.businessDaysBetween(earlierDayOne, laterDayOne);
      LocalDate earlier = earlierNormallyShifted;
      while (!calendar.isBusinessDay(earlier) || calendar.isBusinessDay(earlier.plusDays(1)))
        earlier = calendar.nextBusinessDay(earlier);
      LocalDate later = earlier;
      for (long i = 0; i < businessGap; i++) later = calendar.nextBusinessDay(later);
      if (dayOneInternal.isBefore(dayOneExternal)) {
        internal[column] = earlier.toString();
        external[column] = later.toString();
      } else {
        external[column] = earlier.toString();
        internal[column] = later.toString();
      }
    }
  }

  private boolean containsNonBusinessDay(LocalDate earlier, LocalDate later) {
    for (LocalDate date = earlier.plusDays(1); date.isBefore(later); date = date.plusDays(1))
      if (!calendar.isBusinessDay(date)) return true;
    return false;
  }

  private String expectedRow(
      String[] e,
      Map<String, String> recordIds,
      List<Record> made,
      String fund,
      int day,
      int item,
      String label) {
    String type = type(item);
    String internal = mapIds(e[7], recordIds), external = mapIds(e[8], recordIds);
    String reason = e[4],
        pass = e[3],
        outcome = e[2],
        secondary = e[5],
        explained = e[6],
        score = e[9],
        warning = e[10],
        diff = e[11];
    String key = "";
    if ("BREAK".equals(outcome)) {
      String keyRef =
          type.equals("R2B") && reason.startsWith("MANY_TO_ONE")
              ? securityOrRef(type, made.stream().filter(r -> r.side.equals("EXT")).toList())
              : securityOrRef(type, made);
      key = breakKey(type, fund, account(fund, day, item), keyRef, family(reason));
    }
    return row(
        fund, day, "BASE", type, outcome, pass, reason, secondary, explained, internal, external,
        score, warning, diff, key, label);
  }

  private void addEpisodes() {
    // Episode root causes are represented by additional real account-scoped records.
    for (int day = 1; day <= 4; day++)
      addEpisodeRecord("EQUITY_LS", day, "EP1", "R1", "QTY_DIFF", "EP1");
    addEpisodeRecord("EQUITY_LS", 1, "EP2", "R1", "MISSING_EXTERNAL", "EP2");
    for (int day : new int[] {1, 4})
      addEpisodeRecord("EQUITY_LS", day, "EP3", "R2B", "AMOUNT_DIFF", "EP3");
    addEpisodeRecord("EQUITY_LS", 4, "EP4", "R3", "SETTLE_DATE_DIFF", "EP4");
    for (int day : new int[] {2, 3, 4})
      addEpisodeRecord("CREDIT", day, "EP5", "R1", "QTY_DIFF", "EP5");
  }

  private void addEpisodeRecord(
      String fund, int day, String ep, String type, String reason, String label) {
    // Episode rows are injected as account-distinct paired records and get the same key across
    // listed days.
    String account = "INJ-EP-" + ep;
    String sec = "ZZ0000000016";
    String idI = uuid("episode|" + ep + "|" + day + "|I").toString(),
        idE = uuid("episode|" + ep + "|" + day + "|E").toString();
    String sourceI = type.equals("R1") ? "INT_POS" : type.equals("R3") ? "INT_TRD" : "INT_CASH",
        sourceE = type.equals("R1") || type.equals("R3") ? pb(fund) : cust(fund);
    LocalDate date = SimulatorGenerator.DAYS.get(day - 1);
    Map<String, Object> pi = new TreeMap<>(), pe = new TreeMap<>();
    pi.put("account_id", account);
    pe.put("account_id", account);
    pi.put("currency", "USD");
    pe.put("currency", "USD");
    String recI, recE;
    if (type.equals("R1")) {
      pi.put("security_id", sec);
      pe.put("security_id", sec);
      pi.put("quantity", new BigDecimal("300"));
      pe.put("quantity", new BigDecimal("310"));
      pi.put("price", new BigDecimal("30"));
      pe.put("price", new BigDecimal("30"));
      recI = "POSITION";
      recE = "HOLDING";
    } else if (type.equals("R3")) {
      pi.put("security_id", sec);
      pe.put("security_id", sec);
      pi.put("quantity", new BigDecimal("500"));
      pe.put("quantity", new BigDecimal("500"));
      pi.put("price", new BigDecimal("40"));
      pe.put("price", new BigDecimal("40"));
      pi.put("settlement_cash", new BigDecimal("20000"));
      pe.put("settlement_cash", new BigDecimal("20000"));
      pi.put("side", "BUY");
      pe.put("side", "BUY");
      pi.put("trade_date", date.toString());
      pe.put("trade_date", date.toString());
      LocalDate internalSettle = date.plusDays(1);
      pi.put("settlement_date", internalSettle.toString());
      pe.put("settlement_date", date.plusDays(3).toString());
      if (ep.equals("EP4")) {
        pe.put(
            "settlement_date",
            calendar.nextBusinessDay(calendar.nextBusinessDay(internalSettle)).toString());
      }
      pi.put("trade_id", ep);
      pe.put("trade_id", ep);
      pi.put("block_id", ep);
      pe.put("block_id", ep);
      recI = "TRADE_ALLOCATION";
      recE = "TRADE_CONFIRM";
    } else {
      pi.put("signed_amount", new BigDecimal("100"));
      pe.put("signed_amount", new BigDecimal("110"));
      pi.put("movement_id", ep);
      pe.put("movement_id", ep);
      pi.put("movement_type", "TRANSFER");
      pe.put("movement_type", "TRANSFER");
      pi.put("reference", ep);
      pe.put("reference", ep);
      pi.put("value_date", date.toString());
      pe.put("value_date", date.toString());
      recI = recE = "CASH_MOVEMENT";
    }
    if (ep.equals("EP2")) {
      pe = null;
      recE = null;
    }
    if (pe != null && (type.equals("R1") || type.equals("R3")))
      pe.put("external_security_id", externalCode(sourceE, sec));
    for (Record r :
        List.of(
            new Record(
                "INT",
                idI,
                sourceI,
                uuid("batch|" + fund + "|" + date + "|" + sourceI).toString(),
                envelope(seed, idI, sourceI, recI, fund, date, pi),
                pi))) {
      records.add(r.json);
      ids.add(idI);
    }
    if (pe != null) {
      String json = envelope(seed, idE, sourceE, recE, fund, date, pe);
      records.add(json);
      ids.add(idE);
    }
    boolean blockedExternal =
        fund.equals("CREDIT") && day == 3 && (type.equals("R1") || type.equals("R3"));
    String actual = blockedExternal ? "MISSING_EXTERNAL" : reason;
    String pass = "2b", fam = family(actual);
    String ref = type.equals("R1") ? sec : type.equals("R3") ? sec + "|BUY|" + date : ep;
    String signed =
        actual.equals("MISSING_EXTERNAL")
            ? (type.equals("R3") ? "20000.00" : "300.00")
            : reason.equals("QTY_DIFF")
                ? "-10.00"
                : reason.equals("AMOUNT_DIFF")
                    ? "-10.00"
                    : reason.equals("SETTLE_DATE_DIFF") ? "0.00" : "300.00";
    rows.add(
        row(
            fund,
            day,
            "BASE",
            type,
            "BREAK",
            pass,
            actual,
            "",
            "",
            idI,
            pe == null || blockedExternal ? "" : idE,
            "",
            "",
            signed,
            breakKey(type, fund, account, ref, fam),
            blockedExternal ? "S-MISS" : label));
  }

  private Map<String, Object> payload(
      String[] r, String account, String type, String source, int item, int day) {
    Map<String, Object> p = new TreeMap<>();
    p.put("account_id", account);
    if (!r[8].isBlank()) p.put("currency", r[8]);
    for (int ix : new int[] {13, 14, 19, 20})
      if (!r[ix].isBlank())
        p.put(
            switch (ix) {
              case 13 -> "quantity";
              case 14 -> "price";
              case 19 -> "opening_balance";
              default -> "closing_balance";
            },
            new BigDecimal(r[ix]));
    if (type.equals("R1") || type.equals("R3")) {
      String security = r[7];
      if (r[2].equals("EXT")) {
        String mapped = rawInternalSecurity(r[0], security);
        String ext = mapped != null ? externalCode(source, mapped) : security;
        p.put("external_security_id", ext);
        p.put("security_id", mapped != null ? mapped : security);
      } else if (!security.isBlank()) p.put("security_id", security);
    }
    if (type.equals("R1")) p.putIfAbsent("price", new BigDecimal("50"));
    if (type.equals("R3")) {
      p.put("trade_id", "CAT-" + item);
      if (!r[9].isBlank()) p.put("side", r[9]);
      if (!r[10].isBlank()) p.put("trade_date", r[10]);
      if (!r[11].isBlank()) p.put("settlement_date", r[11]);
      if (!r[15].isBlank()) p.put("settlement_cash", new BigDecimal(r[15]));
      p.put("block_id", r[18].isBlank() ? "CAT-" + item : r[18]);
    }
    if (type.equals("R2B")) {
      p.put("movement_id", "CAT-" + item + "-" + r[4]);
      if (!r[12].isBlank()) p.put("value_date", r[12]);
      if (!r[15].isBlank()) p.put("signed_amount", new BigDecimal(r[15]));
      if (!r[16].isBlank()) p.put("movement_type", r[16]);
      if (!r[17].isBlank()) p.put("reference", r[17]);
    }
    return p;
  }

  private String rawInternalSecurity(String caseId, String raw) {
    List<String[]> caseRows = inputs.getOrDefault(caseId, List.of());
    for (String[] x : caseRows) if (x[2].equals("INT") && !x[7].isBlank()) return x[7];
    for (String key : new java.util.TreeSet<>(inputs.keySet())) {
      List<String[]> rows = inputs.get(key);
      String candidate = null;
      boolean sameExternal = false;
      for (String[] x : rows) {
        if (x[2].equals("INT") && !x[7].isBlank()) candidate = x[7];
        if (x[2].equals("EXT") && x[7].equals(raw)) sameExternal = true;
      }
      if (sameExternal && candidate != null) return candidate;
    }
    return null;
  }

  private String recordType(String type, String side, int item) {
    if (type.equals("R1")) return side.equals("INT") ? "POSITION" : "HOLDING";
    if (type.equals("R3")) return side.equals("INT") ? "TRADE_ALLOCATION" : "TRADE_CONFIRM";
    return type.equals("R2A") ? "CASH_BALANCE" : "CASH_MOVEMENT";
  }

  private List<String[]> custom(int item) {
    List<String[]> out = new ArrayList<>();
    if (item == 20) {
      out.add(
          csv("C21,R2b,INT,INT_CASH,I-21,EQUITY_LS,A,,USD,,,,2026-12-23,,,600,TRANSFER,R21,,,"));
      out.add(csv("C21,R2b,EXT,CUST_A,E-21a,EQUITY_LS,A,,USD,,,,2026-12-23,,,200,TRANSFER,R21,,,"));
      out.add(csv("C21,R2b,EXT,CUST_A,E-21b,EQUITY_LS,A,,USD,,,,2026-12-23,,,400,TRANSFER,R21,,,"));
    } else if (item == 21) {
      out.add(
          csv("C21,R2b,INT,INT_CASH,I-21,EQUITY_LS,A,,USD,,,,2026-12-23,,,750,TRANSFER,R21,,,"));
      out.add(csv("C21,R2b,EXT,CUST_A,E-21,EQUITY_LS,A,,EUR,,,,2026-12-23,,,750,TRANSFER,R21,,,"));
    }
    return out;
  }

  private List<String[]> reverseBlock(List<String[]> source) {
    List<String[]> out = new ArrayList<>();
    for (String[] r : source) {
      String[] c = r.clone();
      c[2] = c[2].equals("INT") ? "EXT" : "INT";
      c[3] = c[2].equals("INT") ? "INT_TRD" : "PB_A";
      c[7] = c[2].equals("INT") ? "ZZ0000000057" : "PBA-0005";
      if (c[2].equals("EXT")) c[18] = "B14-" + r[4];
      out.add(c);
    }
    return out;
  }

  private List<String[]> cloneTemplate(String name) {
    return copyRows(inputs.getOrDefault(name, List.of()));
  }

  private static List<String[]> copyRows(List<String[]> rows) {
    return rows.stream().map(String[]::clone).toList();
  }

  private static String type(int item) {
    if (item <= 8) return "R1";
    if (item <= 14) return "R3";
    if (item <= 23) return "R2B";
    return "R2A";
  }

  private static String account(String fund, int day, int item) {
    return "INJ-" + fund + "-D" + day + "-" + String.format("%02d", item == 24 ? 17 : item);
  }

  private static String pb(String fund) {
    return fund.equals("EQUITY_LS") ? "PB_A" : "PB_B";
  }

  private static String cust(String fund) {
    return fund.equals("GLOBAL_MACRO") ? "CUST_B" : "CUST_A";
  }

  private static String externalCode(String source, String isin) {
    String n = isin.substring(2, 11);
    String prefix =
        switch (source) {
          case "CUST_A" -> "CA-";
          case "CUST_B" -> "CB-";
          case "PB_A" -> "PA-";
          case "PB_B" -> "PB-";
          default -> throw new IllegalArgumentException(source);
        };
    return prefix + String.format("%04d", Integer.parseInt(n));
  }

  private static String mapIds(String value, Map<String, String> ids) {
    if (value.isBlank()) return "";
    List<String> out = new ArrayList<>();
    for (String s : value.split("\\|")) out.add(ids.getOrDefault(s, s));
    return out.stream().sorted().collect(java.util.stream.Collectors.joining("|"));
  }

  private static String securityOrRef(String type, List<Record> records) {
    Record r =
        records.stream().filter(x -> x.side.equals("INT")).findFirst().orElse(records.get(0));
    Map<String, Object> p = r.payload;
    return switch (type) {
      case "R1" ->
          String.valueOf(p.getOrDefault("security_id", p.getOrDefault("external_security_id", "")));
      case "R3" -> p.get("security_id") + "|" + p.get("side") + "|" + p.get("trade_date");
      case "R2B" -> String.valueOf(p.getOrDefault("reference", ""));
      default -> String.valueOf(p.getOrDefault("currency", ""));
    };
  }

  private static BigDecimal amount(String type, List<Record> records, String id) {
    for (Record r : records)
      if (r.id.equals(id)) {
        Object v =
            switch (type) {
              case "R1" -> r.payload.get("quantity");
              case "R3" -> r.payload.get("settlement_cash");
              case "R2B" -> r.payload.get("signed_amount");
              case "R2A" -> r.payload.get("closing_balance");
              default -> null;
            };
        return v instanceof BigDecimal b ? b : BigDecimal.ZERO;
      }
    return BigDecimal.ZERO;
  }

  private static String family(String reason) {
    if (reason.startsWith("MISSING_")) return "MISSING";
    if (reason.equals("BALANCE_DIFF")) return "BALANCE";
    if (reason.equals("CCY_MISMATCH")) return "CCY";
    if (reason.equals("SECURITY_ID_UNMAPPED")) return "REFDATA";
    if (reason.equals("DUPLICATE_EXTERNAL")) return "DUPLICATE";
    if (reason.startsWith("MANY_TO_ONE")) return "MANY_TO_ONE";
    return "DIFF";
  }

  private static String breakKey(
      String type, String fund, String account, String ref, String family) {
    return ContentHash.sha256(
        (switch (type) {
              case "R2A" -> "R2a";
              case "R2B" -> "R2b";
              default -> type;
            })
            + "|"
            + fund
            + "|"
            + account
            + "|"
            + ref
            + "|"
            + family);
  }

  private static String row(
      String fund,
      int day,
      String stage,
      String type,
      String outcome,
      String pass,
      String reason,
      String secondary,
      String explained,
      String i,
      String e,
      String score,
      String warning,
      String diff,
      String key,
      String label) {
    return String.join(
        ",",
        List.of(
            fund,
            SimulatorGenerator.DAYS.get(day - 1).toString(),
            stage,
            type,
            outcome,
            pass,
            reason,
            secondary,
            explained,
            i,
            e,
            score,
            warning,
            diff,
            key,
            label));
  }

  private String envelope(
      long seed,
      String id,
      String source,
      String recType,
      String fund,
      LocalDate date,
      Map<String, Object> payload) {
    Map<String, Object> m = new TreeMap<>();
    m.put("schema_version", 1);
    m.put("message_id", id);
    m.put("source_id", source);
    m.put("record_type", recType);
    m.put("fund_id", fund);
    m.put("as_of_date", date.toString());
    m.put("batch_id", uuid("batch|" + fund + "|" + date + "|" + source));
    m.put("produced_at", SimulatorGenerator.produced(date));
    m.put("payload", payload);
    return json(m);
  }

  private UUID uuid(String value) {
    return UUID.nameUUIDFromBytes((seed + "|" + value).getBytes(StandardCharsets.UTF_8));
  }

  private static String json(Object o) {
    try {
      return JSON.writeValueAsString(o);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private void read(String path, Map<String, List<String[]>> target) {
    try (var in = getClass().getResourceAsStream(path)) {
      if (in == null) throw new IllegalStateException("Missing catalogue data " + path);
      try (var br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
        br.readLine();
        for (String line; (line = br.readLine()) != null; ) {
          String[] c = line.split(",", -1);
          target.computeIfAbsent(c[0], x -> new ArrayList<>()).add(c);
        }
      }
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static String[] csv(String row) {
    String[] a = row.split(",", -1);
    if (a.length < 21) {
      String[] b = new String[21];
      java.util.Arrays.fill(b, "");
      System.arraycopy(a, 0, b, 0, a.length);
      return b;
    }
    return a;
  }

  private record Record(
      String side,
      String id,
      String source,
      String batch,
      String json,
      Map<String, Object> payload) {}
}
