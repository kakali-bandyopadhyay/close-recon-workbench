package dev.closerecon.service.runs;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.signoff.UsdEffectStatus;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class UsdEffectTest {
    private static final MatchRecord INTERNAL = record("i", Side.INT, "5", "10", "80", "100", "USD");
    private static final MatchRecord EXTERNAL = record("e", Side.EXT, "3", "12", "70", "90", "USD");

    @Test
    void r1QuantityDifferenceUsesInternalPriceAndFxSnapshot() {
        assertComputed(ReconType.R1, ReasonCode.QTY_DIFF, "40", INTERNAL, EXTERNAL, "2");
    }

    @Test
    void r1MissingOrOneSidedReasonsUsePresentRecordGrossValue() {
        assertComputed(ReconType.R1, ReasonCode.MISSING_EXTERNAL, "50", INTERNAL, null, "1");
    }

    @Test
    void r2aBalanceDifferenceUsesClosingBalanceDifference() {
        assertComputed(ReconType.R2A, ReasonCode.BALANCE_DIFF, "10", INTERNAL, EXTERNAL, "1");
    }

    @Test
    void r2aCurrencyMismatchUsesInternalBalance() {
        assertComputed(ReconType.R2A, ReasonCode.CCY_MISMATCH, "100", INTERNAL, EXTERNAL, "1");
    }

    @Test
    void r2bAmountDifferenceUsesAbsoluteAmountDifference() {
        assertComputed(ReconType.R2B, ReasonCode.AMOUNT_DIFF, "10", movement("i", Side.INT, "80"),
                movement("e", Side.EXT, "70"), "1");
    }

    @Test
    void r2bValueDateDifferenceUsesGrossInternalMovement() {
        assertComputed(ReconType.R2B, ReasonCode.VALUE_DATE_DIFF, "80", movement("i", Side.INT, "80"),
                movement("e", Side.EXT, "70"), "1");
    }

    @Test
    void r2bMissingUsesGrossValueOfTheOnePresent() {
        assertComputed(ReconType.R2B, ReasonCode.MISSING_INTERNAL, "70", null, movement("e", Side.EXT, "70"), "1");
    }

    @Test
    void r3QuantityDifferenceFallsBackToExternalPriceWhenInternalIsInvalid() {
        MatchRecord invalidPrice = record("i", Side.INT, "5", "0", "80", "100", "USD");
        assertComputed(ReconType.R3, ReasonCode.QTY_DIFF, "48", invalidPrice, EXTERNAL, "2");
    }

    @Test
    void r3PriceDifferenceUsesInternalQuantityTimesAbsolutePriceDifference() {
        assertComputed(ReconType.R3, ReasonCode.PRICE_DIFF, "10", INTERNAL, EXTERNAL, "1");
    }

    @Test
    void r3MissingUsesGrossPresentRecord() {
        assertComputed(ReconType.R3, ReasonCode.MISSING_EXTERNAL, "50", INTERNAL, null, "1");
    }

    @Test
    void r4OneSidedAndCurrencyMismatchUseBookPositionExposure() {
        assertComputed(ReconType.R4, ReasonCode.MISSING_EXTERNAL, "100", INTERNAL, null, "2");
        assertComputed(ReconType.R4, ReasonCode.CCY_MISMATCH, "100", INTERNAL, EXTERNAL, "2");
        MatchRecord invalidIbor = record("i", Side.INT, "5", "0", "80", "100", "EUR");
        assertComputed(ReconType.R4, ReasonCode.CCY_MISMATCH, "72", invalidIbor, EXTERNAL, "2");
    }

    @Test
    void r4UsesBookPricesAndFxWithIborPrecedenceAndAborFallback() {
        var ibor = new UsdEffect.PositionValue(new BigDecimal("5"), new BigDecimal("10"), new BigDecimal("2"));
        var abor = new UsdEffect.PositionValue(new BigDecimal("3"), new BigDecimal("12"), new BigDecimal("3"));
        var preferred = UsdEffect.calculateR4(ReasonCode.CCY_MISMATCH, List.of("i"), List.of("a"),
                Map.of("i", ibor), Map.of("a", abor));
        assertThat(preferred.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(preferred.usdEffect()).isEqualByComparingTo("100");
        var fallback = UsdEffect.calculateR4(ReasonCode.CCY_MISMATCH, List.of("i"), List.of("a"),
                Map.of("i", new UsdEffect.PositionValue(new BigDecimal("5"), BigDecimal.ZERO, BigDecimal.ONE)),
                Map.of("a", abor));
        assertThat(fallback.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(fallback.usdEffect()).isEqualByComparingTo("108");
    }

    @Test
    void r4RejectsReasonsWhoseEffectsComeFromValuationCalculation() {
        for (ReasonCode reason : List.of(ReasonCode.QTY_DIFF, ReasonCode.TIMING_EXPLAINED,
                ReasonCode.PRICE_DIFF, ReasonCode.FX_RATE_DIFF, ReasonCode.ACCRUAL_DIFF,
                ReasonCode.VALUATION_INPUT_INVALID)) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> UsdEffect.calculateR4(reason,
                    List.of("i"), List.of("a"), Map.of("i", new UsdEffect.PositionValue(
                            BigDecimal.ONE, BigDecimal.ONE, BigDecimal.ONE)), Map.of()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void r4FixtureOneSidedAndCurrencyMismatchEffectsUseBookFxValues() {
        assertR4Effect(ReasonCode.MISSING_EXTERNAL, "I-V12", null, "100", "50", "1.10", null, "5500.00");
        assertR4Effect(ReasonCode.MISSING_INTERNAL, null, "A-V13", null, null, null, "15000.00", "15000.00");
        assertR4Effect(ReasonCode.CCY_MISMATCH, "I-V14", "A-V14", "100", "60", "1", "6000", "6000.00");
        assertR4Effect(ReasonCode.CCY_MISMATCH, "I-V15", "A-V15", "110", "55", "1", "6050", "6050.00");
    }

    @Test
    void positionValuesKeepQuantityPriceAndFxRateUnrounded() {
        var value = new UsdEffect.PositionValue(new BigDecimal("100.12345"),
                new BigDecimal("60.98765"), new BigDecimal("1.08505"));
        assertThat(value.quantity()).isEqualTo(new BigDecimal("100.12345"));
        assertThat(value.price()).isEqualTo(new BigDecimal("60.98765"));
        assertThat(value.fxToUsd()).isEqualTo(new BigDecimal("1.08505"));
    }

    private static void assertR4Effect(ReasonCode reason, String internalId, String externalId,
                                       String quantity, String price, String fx, String externalValue,
                                       String expected) {
        List<String> internalIds = internalId == null ? List.of() : List.of(internalId);
        List<String> externalIds = externalId == null ? List.of() : List.of(externalId);
        Map<String, UsdEffect.PositionValue> internal = internalId == null ? Map.of() : Map.of(internalId,
                new UsdEffect.PositionValue(new BigDecimal(quantity), new BigDecimal(price), new BigDecimal(fx)));
        Map<String, UsdEffect.PositionValue> external = externalId == null ? Map.of() : Map.of(externalId,
                externalValue == null
                        ? new UsdEffect.PositionValue(new BigDecimal(quantity), new BigDecimal(price), new BigDecimal(fx))
                        : new UsdEffect.PositionValue(BigDecimal.ONE, new BigDecimal(externalValue), BigDecimal.ONE));
        var result = UsdEffect.calculateR4(reason, internalIds, externalIds, internal, external);
        assertThat(result.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(result.usdEffect()).isEqualByComparingTo(expected);
    }

    @Test
    void r5LotBreaksUseLocalExposureAndFxSnapshot() {
        assertComputed(ReconType.R5, ReasonCode.MISSING_EXTERNAL, "100", INTERNAL, null, "2");
        assertComputed(ReconType.R5, ReasonCode.QTY_DIFF, "48", INTERNAL, EXTERNAL, "2");
        assertComputed(ReconType.R5, ReasonCode.LOT_COST_DIFF, "12", INTERNAL, EXTERNAL, "2");
    }

    @Test
    void r5UnmappedLotUsesRemainingQuantityTimesUnitCost() {
        assertComputed(ReconType.R5, ReasonCode.SECURITY_ID_UNMAPPED, "56",
                null, record("a", Side.EXT, "4", "7", null, null, "USD"), "2");
    }

    @Test
    void r5ManyToOneUsesTheSingleTargetLot() {
        MatchRecord firstIbor = record("i1", Side.INT, "2", "5", null, null, "USD");
        MatchRecord secondIbor = record("i2", Side.INT, "3", "5", null, null, "USD");
        MatchRecord aborTarget = record("a1", Side.EXT, "100", "50", null, null, "USD");
        Map<String, MatchRecord> records = Map.of("i1", firstIbor, "i2", secondIbor, "a1", aborTarget);
        var result = UsdEffect.calculate(ReconType.R5, ReasonCode.MANY_TO_ONE_UNRESOLVED,
                List.of("i1", "i2"), List.of("a1"), records, BigDecimal.ONE);
        assertThat(result.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(result.usdEffect()).isEqualByComparingTo("5000");
    }

    @Test
    void invalidPricesAndMissingFxAreInputInvalid() {
        MatchRecord invalidInternal = record("i", Side.INT, "5", "0", null, null, "USD");
        MatchRecord invalidExternal = record("e", Side.EXT, "3", "-1", null, null, "USD");
        assertInvalid(ReconType.R1, ReasonCode.QTY_DIFF, invalidInternal, invalidExternal, BigDecimal.ONE);
        assertInvalid(ReconType.R1, ReasonCode.MISSING_EXTERNAL, invalidInternal, null, BigDecimal.ONE);
        assertInvalid(ReconType.R1, ReasonCode.MISSING_EXTERNAL, INTERNAL, null, null);
    }

    @Test
    void usdFxSnapshotRateIsOne() {
        assertComputed(ReconType.R1, ReasonCode.MISSING_EXTERNAL, "50", INTERNAL, null, "1");
    }

    private static void assertComputed(ReconType type, ReasonCode reason, String expected,
                                       MatchRecord internal, MatchRecord external, String rate) {
        Map<String, MatchRecord> records = new java.util.HashMap<>();
        if (internal != null) records.put(internal.recordId(), internal);
        if (external != null) records.put(external.recordId(), external);
        List<String> internalIds = internal == null ? List.of() : List.of(internal.recordId());
        List<String> externalIds = external == null ? List.of() : List.of(external.recordId());
        var result = type == ReconType.R4
                ? UsdEffect.calculateR4(reason, internalIds, externalIds,
                    positionValues(internal, rate), positionValues(external, rate))
                : UsdEffect.calculate(type, reason, internalIds, externalIds, records, new BigDecimal(rate));
        assertThat(result.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(result.usdEffect()).isEqualByComparingTo(expected);
    }

    private static Map<String, UsdEffect.PositionValue> positionValues(MatchRecord record, String rate) {
        return record == null ? Map.of() : Map.of(record.recordId(), new UsdEffect.PositionValue(
                record.quantity(), record.price(), new BigDecimal(rate)));
    }

    private static void assertInvalid(ReconType type, ReasonCode reason, MatchRecord internal,
                                      MatchRecord external, BigDecimal rate) {
        Map<String, MatchRecord> records = new java.util.HashMap<>();
        if (internal != null) records.put(internal.recordId(), internal);
        if (external != null) records.put(external.recordId(), external);
        var result = UsdEffect.calculate(type, reason, internal == null ? List.of() : List.of(internal.recordId()),
                external == null ? List.of() : List.of(external.recordId()), records, rate);
        assertThat(result.status()).isEqualTo(UsdEffectStatus.INPUT_INVALID);
        assertThat(result.usdEffect()).isNull();
    }

    private static MatchRecord record(String id, Side side, String qty, String price, String amount,
                                      String balance, String ccy) {
        return new MatchRecord(id, side, side == Side.INT ? "INT_TEST" : "EXT_TEST", "F", "A", "SEC", ccy,
                null, null, null, null, decimal(qty), decimal(price), decimal(amount), null, null, null,
                null, decimal(balance));
    }

    private static BigDecimal decimal(String value) {
        return value == null ? null : new BigDecimal(value);
    }

    private static MatchRecord movement(String id, Side side, String amount) {
        return new MatchRecord(id, side, side == Side.INT ? "INT_TEST" : "EXT_TEST", "F", "A", null, "USD",
                null, null, null, null, null, null, decimal(amount), null, null, null, null, null);
    }
}
