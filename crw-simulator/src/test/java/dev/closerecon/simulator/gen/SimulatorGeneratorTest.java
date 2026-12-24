package dev.closerecon.simulator.gen;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.dq.DqChecks;
import dev.closerecon.core.dq.DqRecord;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.hash.ContentHash.MessageDigestRow;
import dev.closerecon.core.model.EnvelopeRules;
import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.SourceId;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;

class SimulatorGeneratorTest {
  private final SimulatorGenerator generator = new SimulatorGenerator(Path.of("..", "config"));
  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  void h1LoadsCalendarFromRepoRootConfig() throws Exception {
    Path repoRootConfig = Path.of("..", "config").toAbsolutePath().normalize();
    Scenario scenario = new SimulatorGenerator(repoRootConfig).generate(42);
    assertThat(scenario.records())
        .anyMatch(raw -> read(raw).path("as_of_date").asText().equals("2026-12-23"));
    assertThat(scenario.records())
        .anyMatch(raw -> read(raw).path("as_of_date").asText().equals("2026-12-24"));
    assertThat(scenario.records())
        .anyMatch(raw -> read(raw).path("as_of_date").asText().equals("2026-12-28"));
  }

  @Test
  void t1DeterministicAcrossSeedsAndWrites() throws Exception {
    Scenario a = generator.generate(42), b = generator.generate(42), other = generator.generate(7);
    assertThat(a).isEqualTo(b);
    assertThat(a.records()).isNotEqualTo(other.records());
    Path x = Files.createTempDirectory("sim-a"), y = Files.createTempDirectory("sim-b");
    a.writeTo(x);
    b.writeTo(y);
    try (var paths = Files.list(x)) {
      for (Path p : paths.toList())
        assertThat(ContentHash.sha256(Files.readAllBytes(p)))
            .isEqualTo(ContentHash.sha256(Files.readAllBytes(y.resolve(p.getFileName()))));
    }
  }

  @Test
  void standardSeed42OutputRemainsByteIdentical() throws Exception {
    Map<String, String> expected = Map.ofEntries(
        Map.entry("ground_truth_episodes.csv", "E2644738B66D0466F84737F6A8065E3538518398BDA45C3091A61BC9D0D91E92"),
        Map.entry("ground_truth_runs.csv", "4A471F411B36858C65FD449361D3C78E10EA04123E9AD3A933756FCB09514D15"),
        Map.entry("ground_truth.csv", "56EC2539D62685CB62D26D3E5899F3D7BA76B318DEB4566A2AAE1BD2B70DEF68"),
        Map.entry("manifests_AFTER_CUTOFF.jsonl", "2CA03C9C2757471314DA80816E32898FFA3DD5DDC1255A179DFF4EDACE2D48E6"),
        Map.entry("manifests_BASE.jsonl", "B0EFB4BBA989637DE2B43B6ECBC892954D389A6196DF0E5D46529421EAD3226D"),
        Map.entry("manifests_CORRECTIONS.jsonl", "FEB894B7DF2B512C0CDDE07A98553F728E0441C6BD6FF2EEC78FD7BC7303684D"),
        Map.entry("manifests_LATE.jsonl", "D3DE509325C68FDB53D17FC22C7AB5BBC20D28B75BE509050983DB23B00DD125"),
        Map.entry("publish_plan.csv", "271D6C929A87E8144C025E3EC239F0A577EAAE01D862E050C68E21B4CEDDEEB7"),
        Map.entry("records_AFTER_CUTOFF.jsonl", "545E2AFD266D7EA64FF920CB4028B1A41AA370FED77F90A85C0FA1FE9082663F"),
        Map.entry("records_BASE.jsonl", "DD713150EA9B9B14EA4DB059D49F676F1B57D132AF06FF541FD6C9528D1E9864"),
        Map.entry("records_CORRECTIONS.jsonl", "9789343ED2709A560455CFD646820679A8E2EE3026D88DAE7A6B7B553A692C25"),
        Map.entry("records_LATE.jsonl", "4DDE3EDC438B5482CBFABCD9E45A3091F44499382877D6D35A7DAF77C40B3B79"));
    Path output = Path.of("target", "standard-seed-42-hash-check");
    generator.generate(42).writeTo(output);
    expected.forEach((name, hash) -> assertThat(ContentHash.sha256(readBytes(output.resolve(name))))
        .as(name).isEqualTo(hash.toLowerCase(java.util.Locale.ROOT)));
    try (var files = Files.list(output)) { assertThat(files.count()).isEqualTo(expected.size()); }
  }

  @Test
  void t2ReferenceExpandsWithoutChangingSeedRows() throws Exception {
    Path src = Path.of("..", "config", "reference").toAbsolutePath().normalize(),
        tmp = Files.createTempDirectory("reference");
    for (String f : List.of("securities.csv", "security_xref.csv", "fx_rates.csv"))
      Files.copy(src.resolve(f), tmp.resolve(f));
    List<String> old = Files.readAllLines(tmp.resolve("securities.csv"));
    generator.writeReference(tmp, 42);
    List<String> securities = Files.readAllLines(tmp.resolve("securities.csv")),
        xref = Files.readAllLines(tmp.resolve("security_xref.csv")),
        fx = Files.readAllLines(tmp.resolve("fx_rates.csv"));
    assertThat(securities).hasSize(1531);
    assertThat(securities.subList(0, old.size())).isEqualTo(old);
    assertThat(securities.stream().skip(1).map(s -> s.split(",")[0]).allMatch(DqChecks::validIsin))
        .isTrue();
    assertThat(securities.stream().skip(1501).map(s -> s.split(",")[1]).toList())
        .containsOnly("BOND");
    assertThat(xref).hasSize(7651);
    assertThat(fx).hasSize(34);
    for (String id : securities.stream().skip(1).map(s -> s.split(",")[0]).toList())
      for (String source : List.of("CUST_A", "CUST_B", "PB_A", "PB_B", "ABOR"))
        assertThat(xref).anyMatch(r -> r.endsWith("," + id) && r.startsWith(source + ","));
    assertThat(xref)
        .anyMatch(
            r -> r.startsWith("CUST_B,CB-") && r.endsWith("," + securities.get(11).split(",")[0]));
    assertThat(xref).anyMatch(r -> r.startsWith("ABOR,AB-0008,") && r.endsWith("," + securities.get(8).split(",")[0]));
    assertThat(Files.readAllLines(tmp.resolve("security_terms.csv"))).hasSize(31);
    var referenceHashes = List.of("securities.csv", "security_xref.csv", "fx_rates.csv", "security_terms.csv")
        .stream().map(name -> ContentHash.sha256(readBytes(tmp.resolve(name)))).toList();
    var hashes = xref.stream().map(ContentHash::sha256).toList();
    generator.writeReference(tmp, 42);
    assertThat(List.of("securities.csv", "security_xref.csv", "fx_rates.csv", "security_terms.csv")
        .stream().map(name -> ContentHash.sha256(readBytes(tmp.resolve(name)))).toList()).isEqualTo(referenceHashes);
    assertThat(
            Files.readAllLines(tmp.resolve("security_xref.csv")).stream()
                .map(ContentHash::sha256)
                .toList())
        .isEqualTo(hashes);
  }

  private static byte[] readBytes(Path path) {
    try { return Files.readAllBytes(path); }
    catch (Exception e) { throw new IllegalStateException(e); }
  }

  @Test
  void t3CleanDqBaselineHasNoFindings() throws Exception {
    Scenario s = generator.generate(42, SimConfig.defaults().withoutInjections());
    List<DqRecord> all = new ArrayList<>();
    for (String raw : s.records()) all.add(toDq(mapper.readTree(raw)));
    for (LocalDate date : SimulatorGenerator.DAYS)
      for (String type : List.of("R1", "R2A", "R2B", "R3")) {
        List<DqRecord> current = all.stream().filter(r -> r.asOfDate().equals(date)).toList();
        assertThat(
                DqChecks.evaluate(
                    type,
                    date,
                    current,
                    List.of(),
                    new dev.closerecon.core.calendar.BusinessCalendar(List.of())))
            .as(type + " " + date)
            .isEmpty();
      }
  }

  @Test
  void t4CoverageIncludesReasonLabelsWarningEpisodePatternsAndVolumes() throws Exception {
    Scenario s = generator.generate(42);
    String truth = String.join("\n", s.groundTruth());
    java.util.Set<String> actualIds = new java.util.HashSet<>();
    java.util.Map<String, String> sourceById = new java.util.HashMap<>();
    for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE"))
      for (String raw : s.recordsFor(phase)) {
        JsonNode n = read(raw);
        String id = n.path("message_id").asText();
        actualIds.add(id);
        sourceById.put(id, n.path("source_id").asText());
      }
    for (String row : s.groundTruth().stream().skip(1).toList()) {
      String[] c = row.split(",", -1);
      for (int idx : List.of(9, 10))
        if (!c[idx].isBlank())
          for (String id : c[idx].split("\\|"))
            assertThat(actualIds).as("ground-truth record id").contains(id);
    }
    for (String raw : s.records()) {
      JsonNode n = mapper.readTree(raw);
      assertThat(n.path("record_type").asText()).isNotBlank();
    }
    long intPositions =
        s.records().stream()
            .map(this::read)
            .filter(
                n ->
                    n.path("source_id").asText().equals("INT_POS")
                        && n.path("record_type").asText().equals("POSITION"))
            .count();
    assertThat(intPositions).isGreaterThanOrEqualTo(3L * 4 * 200);
    for (String fund : SimulatorGenerator.FUNDS)
      for (LocalDate date : SimulatorGenerator.DAYS) {
        List<JsonNode> r1 =
            SimulatorGenerator.matchingRows(s, fund, date, "R1").stream().map(this::read).toList();
        List<JsonNode> baselineR1 =
            r1.stream()
                .filter(n -> !n.path("payload").path("account_id").asText().startsWith("INJ-"))
                .toList();
        assertThat(
                baselineR1.stream()
                    .filter(n -> n.path("source_id").asText().equals("INT_POS"))
                    .count())
            .isEqualTo(200);
        long expectedExternal =
            fund.equals("CREDIT") && date.equals(SimulatorGenerator.DAYS.get(2)) ? 100 : 200;
        assertThat(
                baselineR1.stream()
                    .filter(n -> !n.path("source_id").asText().startsWith("INT_"))
                    .count())
            .isEqualTo(expectedExternal);
        assertThat(
                r1.stream()
                    .filter(n -> !n.path("source_id").asText().startsWith("INT_"))
                    .collect(
                        java.util.stream.Collectors.groupingBy(
                            n -> n.path("payload").path("account_id").asText(),
                            java.util.stream.Collectors.mapping(
                                n -> n.path("source_id").asText(),
                                java.util.stream.Collectors.toSet())))
                    .values()
                    .stream()
                    .allMatch(sources -> sources.size() == 1))
            .isTrue();
        List<JsonNode> r2b =
            SimulatorGenerator.matchingRows(s, fund, date, "R2B").stream().map(this::read).toList();
        assertThat(r2b)
            .allMatch(
                n ->
                    n.path("record_type").asText().equals("CASH_MOVEMENT")
                        && !n.path("source_id").asText().equals("INT_TRD"));
      }
    var events = dev.closerecon.simulator.SimulatorApplication.publishEvents(s, "BASE", null, null);
    assertThat(dev.closerecon.simulator.SimulatorApplication.publishEvents(s, "BASE", null, null))
        .isEqualTo(events);
    int firstManifest = -1, lastRecord = -1;
    for (int i = 0; i < events.size(); i++) {
      if (events.get(i).manifest() && firstManifest < 0) firstManifest = i;
      if (!events.get(i).manifest()) lastRecord = i;
    }
    assertThat(firstManifest).isGreaterThanOrEqualTo(0);
    assertThat(lastRecord).isGreaterThan(firstManifest);
    var correctionEvents =
        dev.closerecon.simulator.SimulatorApplication.publishEvents(s, "CORRECTIONS", null, null);
    assertThat(
            correctionEvents.stream()
                .map(dev.closerecon.simulator.SimulatorApplication.PublishEvent::batchSeq)
                .distinct()
                .toList())
        .containsExactly(3, 2);
    for (String fund : SimulatorGenerator.FUNDS)
      for (LocalDate date : SimulatorGenerator.DAYS)
        for (String type : List.of("R1", "R2A", "R2B", "R3"))
          for (String stage : List.of("BASE", "FINAL")) {
            List<String> active = activeStage(s, fund, date, stage),
                eligible = SimulatorGenerator.matchingRows(active, fund, date, type);
            var rows =
                s.groundTruth().stream()
                    .skip(1)
                    .filter(
                        r -> {
                          String[] c = r.split(",", -1);
                          return c[0].equals(fund)
                              && c[1].equals(date.toString())
                              && c[2].equals(stage)
                              && c[3].equals(type);
                        })
                    .toList();
            for (String raw : eligible) {
              String id = read(raw).path("message_id").asText();
              long appearances =
                  rows.stream()
                      .filter(
                          r -> {
                            String[] c = r.split(",", -1);
                            return java.util.Arrays.asList(c[9].split("\\|", -1)).contains(id)
                                || java.util.Arrays.asList(c[10].split("\\|", -1)).contains(id);
                          })
                      .count();
              assertThat(appearances)
                  .as(fund + " " + date + " " + stage + " " + type + " " + id)
                  .isEqualTo(1);
            }
          }
    var notSimulatedYet =
        java.util.EnumSet.range(
            dev.closerecon.core.model.ReasonCode.TIMING_EXPLAINED,
            dev.closerecon.core.model.ReasonCode.LOT_RELIEF_METHOD_MISMATCH);
    for (var code : java.util.EnumSet.complementOf(notSimulatedYet))
      assertThat(truth.split("," + code.name() + ",", -1).length - 1)
          .as(code.name())
          .isGreaterThanOrEqualTo(2);
    assertThat(truth.split("PRICE_WARNING", -1).length - 1).isGreaterThanOrEqualTo(2);
    assertThat(
            s.groundTruth().stream()
                .skip(1)
                .map(r -> r.split(",", -1))
                .filter(c -> c[4].equals("MATCH") && c[5].equals("3") && c[3].equals("R2B"))
                .count())
        .isGreaterThanOrEqualTo(2);
    assertThat(
            s.groundTruth().stream()
                .skip(1)
                .map(r -> r.split(",", -1))
                .filter(c -> c[4].equals("MATCH") && c[5].equals("3") && c[3].equals("R3"))
                .count())
        .isGreaterThanOrEqualTo(2);
    for (String raw : s.groundTruth().stream().skip(1).toList()) {
      String[] c = raw.split(",", -1);
      if (c[5].equals("3")) {
        long ints =
            java.util.Arrays.stream(c[9].split("\\|", -1))
                .filter(id -> !id.isBlank() && sourceById.getOrDefault(id, "").startsWith("INT_"))
                .count();
        long exts =
            java.util.Arrays.stream(c[10].split("\\|", -1))
                .filter(id -> !id.isBlank() && !sourceById.getOrDefault(id, "").startsWith("INT_"))
                .count();
        if (Math.max(ints, exts) > 8)
          assertThat(c[6]).as("pass-3 candidate limit").isEqualTo("MANY_TO_ONE_UNRESOLVED");
      }
    }
    assertThat(s.groundTruthEpisodes()).hasSizeGreaterThanOrEqualTo(5);
    for (String ep : List.of("EP1", "EP2", "EP3", "EP4", "EP5")) {
      String[] source =
          s.groundTruth().stream()
              .skip(1)
              .map(r -> r.split(",", -1))
              .filter(c -> c[2].equals("FINAL") && c[15].equals(ep))
              .findFirst()
              .orElseThrow();
      List<String[]> episodeRows =
          s.groundTruthEpisodes().stream()
              .skip(1)
              .map(r -> r.split(",", -1))
              .filter(
                  c ->
                      c[0].equals(ep.equals("EP5") ? "CREDIT" : "EQUITY_LS")
                          && c[2].equals(source[14]))
              .toList();
      assertThat(episodeRows).as(ep).isNotEmpty();
      assertThat(episodeRows.size()).as(ep + " episodes").isEqualTo(ep.equals("EP3") ? 2 : 1);
    }
    String[] ep1 =
        s.groundTruth().stream()
            .skip(1)
            .map(r -> r.split(",", -1))
            .filter(c -> c[2].equals("FINAL") && c[15].equals("EP1"))
            .findFirst()
            .orElseThrow();
    assertThat(
            s.groundTruthEpisodes().stream()
                .skip(1)
                .map(r -> r.split(",", -1))
                .filter(c -> c[2].equals(ep1[14]))
                .findFirst()
                .orElseThrow())
        .contains("2026-12-23", "2026-12-29", "OPEN", "3", "2-5");
    assertEpisode(s, "EP2", 1, "2026-12-23", "2026-12-23", "2026-12-24", "RESOLVED", "", "");
    assertEpisode(s, "EP3", 1, "2026-12-23", "2026-12-23", "2026-12-24", "RESOLVED", "", "");
    assertEpisode(s, "EP3", 2, "2026-12-29", "2026-12-29", "", "OPEN", "0", "0-1");
    assertEpisode(s, "EP4", 1, "2026-12-29", "2026-12-29", "", "OPEN", "0", "0-1");
    assertEpisode(s, "EP5", 1, "2026-12-24", "2026-12-29", "", "OPEN", "2", "2-5");
    for (String type : List.of("R1", "R2A", "R2B", "R3"))
      for (String fund : SimulatorGenerator.FUNDS)
        for (LocalDate date : SimulatorGenerator.DAYS) {
          List<JsonNode> data =
              SimulatorGenerator.matchingRows(s, fund, date, type).stream()
                  .map(this::read)
                  .toList();
          var groups =
              data.stream()
                  .collect(
                      java.util.stream.Collectors.groupingBy(
                          n -> {
                            JsonNode p = n.path("payload");
                            return switch (type) {
                              case "R1" ->
                                  p.path("account_id").asText()
                                      + "|"
                                      + p.path("security_id").asText();
                              case "R2B" ->
                                  p.path("account_id").asText()
                                      + "|"
                                      + p.path("reference").asText()
                                      + "|"
                                      + p.path("movement_type").asText();
                              default ->
                                  p.path("account_id").asText() + "|" + p.path("trade_id").asText();
                            };
                          }));
          assertThat(groups.values().stream().mapToInt(List::size).max().orElse(0))
              .as(type + " bucket size")
              .isLessThanOrEqualTo(10);
        }
  }

  private List<String> activeStage(Scenario s, String fund, LocalDate date, String stage)
      throws Exception {
    java.util.Map<String, String> active = new java.util.TreeMap<>();
    for (String raw : s.records()) {
      JsonNode n = mapper.readTree(raw);
      if (fund.equals(n.path("fund_id").asText())
          && date.toString().equals(n.path("as_of_date").asText()))
        active.put(n.path("message_id").asText(), raw);
    }
    if (stage.equals("FINAL")) {
      java.util.Map<String, Integer> seq = new java.util.HashMap<>();
      for (String raw : s.correctionManifests()) {
        JsonNode m = mapper.readTree(raw);
        seq.put(m.path("batch_id").asText(), m.path("batch_seq").asInt());
      }
      for (String raw :
          s.corrections().stream()
              .filter(
                  raw -> {
                    try {
                      JsonNode n = mapper.readTree(raw);
                      return fund.equals(n.path("fund_id").asText())
                          && date.toString().equals(n.path("as_of_date").asText());
                    } catch (Exception e) {
                      throw new IllegalStateException(e);
                    }
                  })
              .sorted(
                  java.util.Comparator.comparingInt(
                      raw -> {
                        try {
                          return seq.get(mapper.readTree(raw).path("batch_id").asText());
                        } catch (Exception e) {
                          throw new IllegalStateException(e);
                        }
                      }))
              .toList()) {
        JsonNode c = mapper.readTree(raw);
        if (!c.path("corrects").isNull()) active.remove(c.path("corrects").asText());
        if (!c.path("action").asText().equals("CANCEL"))
          active.put(c.path("message_id").asText(), raw);
      }
    }
    return List.copyOf(active.values());
  }

  private void assertEpisode(
      Scenario s,
      String label,
      int episode,
      String first,
      String last,
      String resolved,
      String status,
      String age,
      String bucket) {
    String[] gt =
        s.groundTruth().stream()
            .skip(1)
            .map(r -> r.split(",", -1))
            .filter(c -> c[2].equals("FINAL") && c[15].equals(label))
            .findFirst()
            .orElseThrow();
    String[] row =
        s.groundTruthEpisodes().stream()
            .skip(1)
            .map(r -> r.split(",", -1))
            .filter(
                c ->
                    c[0].equals(gt[0])
                        && c[1].equals(gt[3])
                        && c[2].equals(gt[14])
                        && c[3].equals(Integer.toString(episode)))
            .findFirst()
            .orElseThrow();
    assertThat(row).contains(first, last, resolved, status, age, bucket);
  }

  @Test
  void t5ManifestCountsAndHashesMatchRecords() throws Exception {
    Scenario s = generator.generate(42);
    var byBatch = new java.util.HashMap<String, List<MessageDigestRow>>();
    for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE"))
      for (String raw : s.recordsFor(phase)) {
        JsonNode r = mapper.readTree(raw);
        String payload = r.has("payload") ? r.path("payload").toString() : "{}";
        byBatch
            .computeIfAbsent(r.path("batch_id").asText(), k -> new ArrayList<>())
            .add(new MessageDigestRow(r.path("message_id").asText(), ContentHash.payload(payload)));
      }
    for (String phase : List.of("BASE", "CORRECTIONS", "AFTER_CUTOFF", "LATE"))
      for (String raw : s.manifestsFor(phase)) {
        JsonNode m = mapper.readTree(raw);
        var rows = byBatch.get(m.path("batch_id").asText());
        assertThat(rows).hasSize(m.path("record_count").asInt());
        assertThat(ContentHash.batch(rows)).isEqualTo(m.path("content_hash").asText());
      }
    List<JsonNode> correctionNodes = s.corrections().stream().map(this::read).toList();
    for (JsonNode r : correctionNodes) {
      int seq =
          mapper
              .readTree(
                  s.correctionManifests().stream()
                      .filter(
                          m -> {
                            try {
                              return mapper
                                  .readTree(m)
                                  .path("batch_id")
                                  .asText()
                                  .equals(r.path("batch_id").asText());
                            } catch (Exception e) {
                              throw new IllegalStateException(e);
                            }
                          })
                      .findFirst()
                      .orElseThrow())
              .path("batch_seq")
              .asInt();
      assertThat(
              EnvelopeRules.validForBatch(
                  r.path("action").asText(),
                  !r.path("corrects").isNull()
                      ? java.util.UUID.fromString(r.path("corrects").asText())
                      : null,
                  "CORRECTION",
                  seq))
          .isTrue();
    }
    assertThat(correctionNodes.get(0).path("corrects").asText())
        .isEqualTo(correctionNodes.get(1).path("message_id").asText());
    java.util.Set<String> active = new java.util.HashSet<>();
    String x = null, y = null;
    for (String raw : s.records()) {
      JsonNode r = read(raw);
      if (r.path("fund_id").asText().equals("EQUITY_LS")
          && r.path("as_of_date").asText().equals("2026-12-24")
          && r.path("source_id").asText().equals("INT_POS")
          && r.path("payload").path("account_id").asText().startsWith("EQ-24-SEC-")
          && java.util.Set.of("ZZ0000000016", "ZZ0000000024")
              .contains(r.path("payload").path("security_id").asText())) {
        String id = r.path("message_id").asText();
        active.add(id);
        if (r.path("payload").path("security_id").asText().equals("ZZ0000000016")) x = id;
        if (r.path("payload").path("security_id").asText().equals("ZZ0000000024")) y = id;
      }
    }
    assertThat(x).isNotNull();
    assertThat(y).isNotNull();
    for (JsonNode r :
        correctionNodes.stream()
            .sorted(
                java.util.Comparator.comparingInt(
                    n ->
                        n.path("batch_id")
                                .asText()
                                .equals(
                                    read(s.correctionManifests().get(1)).path("batch_id").asText())
                            ? 0
                            : 1))
            .toList()) {
      String action = r.path("action").asText(), id = r.path("message_id").asText();
      if (!r.path("corrects").isNull()) active.remove(r.path("corrects").asText());
      if (!action.equals("CANCEL")) active.add(id);
    }
    assertThat(active)
        .contains(correctionNodes.get(0).path("message_id").asText())
        .doesNotContain(x, y, correctionNodes.get(1).path("message_id").asText());
    assertThat(active).contains(correctionNodes.get(3).path("message_id").asText());
  }

  private JsonNode read(String s) {
    try {
      return mapper.readTree(s);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private DqRecord toDq(JsonNode n) {
    JsonNode p = n.path("payload");
    String rt = n.path("record_type").asText();
    return new DqRecord(
        n.path("message_id").asText(),
        SourceId.valueOf(n.path("source_id").asText()),
        n.path("fund_id").asText(),
        LocalDate.parse(n.path("as_of_date").asText()),
        rt,
        p.path("account_id").asText(null),
        p.path("security_id").asText(null),
        p.path("currency").asText(null),
        dec(p, "quantity"),
        dec(p, "price"),
        dec(p, "opening_balance"),
        dec(p, "closing_balance"),
        p.path("movement_id").asText(null),
        date(p, "value_date"),
        dec(p, "signed_amount"),
        p.has("movement_type") ? MovementType.valueOf(p.path("movement_type").asText()) : null,
        p.path("reference").asText(null),
        p.path("trade_id").asText(null),
        p.path("block_id").asText(null),
        p.path("side").asText(null),
        date(p, "trade_date"),
        date(p, "settlement_date"),
        dec(p, "settlement_cash"),
        p.toString());
  }

  private static BigDecimal dec(JsonNode n, String f) {
    return n.has(f) ? n.get(f).decimalValue() : null;
  }

  private static LocalDate date(JsonNode n, String f) {
    return n.has(f) ? LocalDate.parse(n.get(f).asText()) : null;
  }
}
