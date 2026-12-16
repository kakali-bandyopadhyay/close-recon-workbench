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
        var result = UsdEffect.calculate(type, reason, internal == null ? List.of() : List.of(internal.recordId()),
                external == null ? List.of() : List.of(external.recordId()), records, new BigDecimal(rate));
        assertThat(result.status()).isEqualTo(UsdEffectStatus.COMPUTED);
        assertThat(result.usdEffect()).isEqualByComparingTo(expected);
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
