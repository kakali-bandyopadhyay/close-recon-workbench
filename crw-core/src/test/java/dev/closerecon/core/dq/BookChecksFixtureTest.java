package dev.closerecon.core.dq;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.*;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;
import org.junit.jupiter.api.Test;

class BookChecksFixtureTest {
  private static final LocalDate AS_OF = LocalDate.parse("2026-12-23");

  @Test
  void dqOracleCasesMatchBookChecks() throws Exception {
    Map<String, List<String[]>> input = rows("../fixtures/k3_dq_input.csv");
    List<String[]> expected = rows("../fixtures/k3_dq_expected.csv").get("all");
    for (String[] oracle : expected) {
      String caseId = oracle[0];
      String type = oracle[1];
      String book = oracle[2];
      String code = oracle[3];
      var records = input.getOrDefault(caseId, List.of());
      List<LotRecord> lots = records.stream().filter(r -> r[1].endsWith("_LOT"))
          .map(r -> lot(r, book)).toList();
      List<PositionRecord> positions = records.stream().filter(r -> r[1].equals("INT_POSITION"))
          .map(BookChecksFixtureTest::position).toList();
      List<AborPositionRecord> aborPositions = records.stream().filter(r -> r[1].equals("ABOR_POSITION"))
          .map(BookChecksFixtureTest::aborPosition).toList();
      List<IborValuationRecord> valuations = records.stream().filter(r -> r[1].equals("IBOR_VALUATION"))
          .map(BookChecksFixtureTest::valuation).toList();
      List<TradeRecord> sells = records.stream().filter(r -> r[1].equals("SELL"))
          .map(BookChecksFixtureTest::sell).toList();
      List<DqResult> result = switch (code) {
        case "LOT_POSITION_INTEGRITY" -> book.equals("ABOR")
            ? BookChecks.aborLotPositionIntegrity(lots, aborPositions)
            : BookChecks.lotPositionIntegrity(book, lots, positions);
        case "LOT_OPEN_INVARIANT" -> BookChecks.lotOpenInvariant(book, lots, AS_OF);
        case "LOT_SEQ_INVALID" -> BookChecks.lotSequenceInvalid(book, lots);
        case "LOT_RELIEF_SUM" -> BookChecks.lotReliefSum(lots, sells);
        case "R4_KEY_DUPLICATE" -> BookChecks.r4KeyDuplicate(positions, valuations, aborPositions);
        case "IBOR_VALUATION_ORPHAN" -> BookChecks.iborValuationOrphan(valuations, positions);
        case "MISSING_SECURITY_TERMS" -> BookChecks.missingSecurityTerms(valuations,
            Set.of("ZZ0000000099"), Set.of());
        default -> List.of();
      };
      assertThat(result.stream().map(DqResult::code).toList())
          .as(caseId + " " + type + " " + book).isEqualTo(code.isBlank() ? List.of() : List.of(code));
      if (!code.isBlank()) {
        assertThat(result).hasSize(1);
        assertThat(result.getFirst().severity().name()).isEqualTo(oracle[4]);
      }
    }
  }

  private static Map<String, List<String[]>> rows(String path) throws Exception {
    List<String> lines = Files.readAllLines(Path.of(path));
    Map<String, List<String[]>> result = new HashMap<>();
    if (path.endsWith("expected.csv")) {
      List<String[]> all = lines.stream().skip(1).map(line -> line.split(",", -1)).toList();
      result.put("all", all);
      return result;
    }
    for (String line : lines.stream().skip(1).toList()) {
      String[] fields = line.split(",", -1);
      result.computeIfAbsent(fields[0], ignored -> new ArrayList<>()).add(fields);
    }
    return result;
  }

  private static FeedRecord feed(String[] row, SourceId source, String type) {
    return new FeedRecord(new MessageIdentity(UUID.fromString(row[2]), null, CorrectionAction.ADD, ""), source,
        "EQUITY_LS", AS_OF, type, "A", row[12], "USD", "", null);
  }

  private static LotRecord lot(String[] r, String book) {
    SourceId source = book.equals("ABOR") ? SourceId.ABOR : SourceId.INT_IBOR;
    return new LotRecord(feed(r, source, r[1]), r[3], LocalDate.parse(r[4]),
        r[5].isBlank() ? null : Instant.parse(r[5]), Long.parseLong(r[6]), dec(r[7]), dec(r[8]),
        dec(r[9]), dec(r[10]), LotStatus.OPEN);
  }

  private static PositionRecord position(String[] r) {
    return new PositionRecord(feed(r, SourceId.INT_POS, r[1]), dec(r[11]), BigDecimal.TEN);
  }

  private static AborPositionRecord aborPosition(String[] r) {
    return new AborPositionRecord(feed(r, SourceId.ABOR, r[1]), dec(r[11]), BigDecimal.TEN,
        BigDecimal.TEN, "fixture", null, BigDecimal.ONE, null, null);
  }

  private static IborValuationRecord valuation(String[] r) {
    return new IborValuationRecord(feed(r, SourceId.INT_IBOR, r[1]), BigDecimal.TEN, "fixture",
        null, BigDecimal.ONE, dec(r[13]), "30/360");
  }

  private static TradeRecord sell(String[] r) {
    return new TradeRecord(feed(r, SourceId.INT_TRD, "TRADE_ALLOCATION"), "T", null, "SELL", AS_OF,
        AS_OF, dec(r[11]), BigDecimal.TEN, BigDecimal.ZERO);
  }

  private static BigDecimal dec(String value) { return value.isBlank() ? null : new BigDecimal(value); }
}
