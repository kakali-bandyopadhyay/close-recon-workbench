package dev.closerecon.service;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.Set;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.UsdEffectStatus;
import dev.closerecon.service.runs.UsdEffect;

class BreakDetailsSchemaTest {
  @Test
  void everyDeclaredKindHasAValidExampleAndUnknownKindsFail() {
    BreakDetailsSchemaAssertions.assertEveryKindHasAValidExample();
  }

  @Test
  void schemaListsOnlyKindsTheMatcherCanEmit() {
    assertThat(BreakDetailsSchemaAssertions.declaredKinds()).isEqualTo(Set.of(
        "R1.MISSING_INTERNAL", "R1.MISSING_EXTERNAL", "R1.QTY_DIFF", "R1.CCY_MISMATCH",
        "R1.SECURITY_ID_UNMAPPED", "R1.DUPLICATE_EXTERNAL",
        "R2A.MISSING_INTERNAL", "R2A.MISSING_EXTERNAL", "R2A.BALANCE_DIFF", "R2A.CCY_MISMATCH",
        "R2B.MISSING_INTERNAL", "R2B.MISSING_EXTERNAL", "R2B.AMOUNT_DIFF", "R2B.VALUE_DATE_DIFF",
        "R2B.CCY_MISMATCH", "R2B.MANY_TO_ONE_UNRESOLVED", "R2B.MANY_TO_ONE_AMBIGUOUS",
        "R3.MISSING_INTERNAL", "R3.MISSING_EXTERNAL", "R3.QTY_DIFF", "R3.PRICE_DIFF",
        "R3.SETTLE_DATE_DIFF", "R3.CCY_MISMATCH", "R3.SECURITY_ID_UNMAPPED", "R3.DUPLICATE_EXTERNAL",
        "R3.MANY_TO_ONE_UNRESOLVED", "R3.MANY_TO_ONE_AMBIGUOUS",
        "R4.MISSING_INTERNAL", "R4.MISSING_EXTERNAL", "R4.QTY_DIFF", "R4.TIMING_EXPLAINED",
        "R4.PRICE_DIFF", "R4.FX_RATE_DIFF", "R4.ACCRUAL_DIFF", "R4.VALUATION_INPUT_INVALID",
        "R4.CCY_MISMATCH", "R4.SECURITY_ID_UNMAPPED", "R4.DUPLICATE_EXTERNAL",
        "R5.MISSING_INTERNAL", "R5.MISSING_EXTERNAL", "R5.QTY_DIFF", "R5.LOT_COST_DIFF",
        "R5.CCY_MISMATCH", "R5.SECURITY_ID_UNMAPPED", "R5.BOOK_COST_DIFF",
        "R5.LOT_RELIEF_METHOD_MISMATCH", "R5.MANY_TO_ONE_UNRESOLVED", "R5.MANY_TO_ONE_AMBIGUOUS"));
    assertThat(BreakDetailsSchemaAssertions.declaredKinds()).doesNotContain("R5.DUPLICATE_EXTERNAL");
  }

  @Test
  void everyKindHasAnEffectRuleOrIsNotApplicable() {
    Set<String> exemptions = Set.of("R4.QTY_DIFF", "R4.TIMING_EXPLAINED", "R4.PRICE_DIFF",
        "R4.FX_RATE_DIFF", "R4.ACCRUAL_DIFF", "R4.VALUATION_INPUT_INVALID", "R5.BOOK_COST_DIFF",
        "R5.LOT_RELIEF_METHOD_MISMATCH");
    Set<String> computed = new java.util.HashSet<>();
    for (String kind : BreakDetailsSchemaAssertions.declaredKinds()) {
      if (exemptions.contains(kind)) continue;
      String[] parts = kind.split("\\.");
      ReconType type = ReconType.valueOf(parts[0]);
      ReasonCode reason = ReasonCode.valueOf(parts[1]);
      MatchRecord i1 = record("i1", Side.INT);
      MatchRecord i2 = record("i2", Side.INT);
      MatchRecord e = record("e", Side.EXT);
      Map<String, MatchRecord> records = Map.of("i1", i1, "i2", i2, "e", e);
      List<String> internalIds = reason.name().startsWith("MANY_TO_ONE") ? List.of("i1", "i2") : List.of("i1");
      List<String> externalIds = List.of("e");
      var result = type == ReconType.R4
          ? UsdEffect.calculateR4(reason, internalIds, externalIds,
              Map.of("i1", new UsdEffect.PositionValue(new BigDecimal("5"), new BigDecimal("10"), BigDecimal.ONE)),
              Map.of("e", new UsdEffect.PositionValue(new BigDecimal("5"), new BigDecimal("10"), BigDecimal.ONE)))
          : UsdEffect.calculate(type, reason, internalIds, externalIds, records, BigDecimal.ONE);
      assertThat(result.status()).as(kind).isEqualTo(UsdEffectStatus.COMPUTED);
      computed.add(kind);
    }
    assertThat(computed).containsExactlyInAnyOrderElementsOf(
        BreakDetailsSchemaAssertions.declaredKinds().stream().filter(kind -> !exemptions.contains(kind)).toList());
  }

  private static MatchRecord record(String id, Side side) {
    return new MatchRecord(id, side, "SRC", "F", "A", "SEC", "USD", null, null, null, null,
        new BigDecimal("5"), new BigDecimal("10"), new BigDecimal("80"), null, null, null, null,
        new BigDecimal("100"));
  }
}
