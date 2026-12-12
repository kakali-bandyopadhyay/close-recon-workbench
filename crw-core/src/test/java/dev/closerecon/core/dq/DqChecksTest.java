package dev.closerecon.core.dq;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.DqSeverity;
import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.SourceId;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

class DqChecksTest {
    private static final LocalDate D = LocalDate.parse("2026-12-28");
    private static final BusinessCalendar CALENDAR = new BusinessCalendar(List.of(LocalDate.parse("2026-12-25")));

    @Test void rollforwardAllowsOneCentAndFlagsLargerDifference() {
        DqRecord balance = row("bal", SourceId.INT_CASH, "CASH_BALANCE", "100", null, "10", "10.01", null, null, null, null);
        DqRecord within = row("mov", SourceId.INT_CASH, "CASH_MOVEMENT", "100", null, null, null, null, "0.01", null, null);
        assertThat(find("R2A", List.of(balance, within), List.of(), "STATEMENT_ROLLFORWARD_BREAK")).isEmpty();
        DqRecord outside = row("mov2", SourceId.INT_CASH, "CASH_MOVEMENT", "100", null, null, null, null, "0.03", null, null);
        DqResult result = find("R2A", List.of(balance, outside), List.of(), "STATEMENT_ROLLFORWARD_BREAK").orElseThrow();
        assertThat(result.severity()).isEqualTo(DqSeverity.BLOCKING);
        assertThat(result.count()).isEqualTo(1);
    }

    @Test void openingBalanceMatchesPreviousCloseOrWarns() {
        DqRecord previous = rowAt("prior", SourceId.INT_CASH, D.minusDays(1), "CASH_BALANCE", "100", null, "10", "20", null, null, null, null);
        DqRecord matching = row("current", SourceId.INT_CASH, "CASH_BALANCE", "100", null, "20", "20", null, null, null, null);
        assertThat(find("R2A", List.of(matching), List.of(previous), "OPENING_NE_PRIOR_CLOSING")).isEmpty();
        DqRecord mismatch = row("current2", SourceId.INT_CASH, "CASH_BALANCE", "100", null, "21", "21", null, null, null, null);
        assertThat(find("R2A", List.of(mismatch), List.of(previous), "OPENING_NE_PRIOR_CLOSING")).isPresent();
    }

    @Test void duplicateBusinessPayloadIsWarnedOnlyWhenMessageIdsDiffer() {
        DqRecord first = row("one", SourceId.INT_POS, "POSITION", "A", "ZZ0000000016", null, null, null, null, null, "same");
        DqRecord identical = row("two", SourceId.INT_POS, "POSITION", "A", "ZZ0000000016", null, null, null, null, null, "same");
        assertThat(find("R1", List.of(first), List.of(), "DUPLICATE_RECORD")).isEmpty();
        DqResult result = find("R1", List.of(first, identical), List.of(), "DUPLICATE_RECORD").orElseThrow();
        assertThat(result.count()).isEqualTo(2);
        assertThat(result.severity()).isEqualTo(DqSeverity.WARNING);
    }

    @Test void stalePriceRequiresPreviousDayPriceForSameSourceAndSecurity() {
        DqRecord prior = withPrice(rowAt("prior", SourceId.INT_POS, D.minusDays(1), "POSITION", "A", "ZZ0000000016", null, null, null, null, null, "prior"), "10");
        DqRecord changed = withPrice(row("today", SourceId.INT_POS, "POSITION", "A", "ZZ0000000016", null, null, null, null, null, "today"), "12");
        assertThat(find("R1", List.of(changed), List.of(prior), "STALE_PRICE")).isEmpty();
        DqRecord same = withPrice(changed, "10");
        assertThat(find("R1", List.of(same), List.of(prior), "STALE_PRICE")).isPresent();
    }

    @Test void cashSettlementCheckAllowsCentTolerance() {
        DqRecord trade = trade("trade", "100.01");
        DqRecord within = settlement("cash", "100");
        assertThat(find("R2B", List.of(trade, within), List.of(), "CASH_POSITION_INCONSISTENT")).isEmpty();
        DqRecord outside = settlement("cash2", "99.98");
        assertThat(find("R2B", List.of(trade, outside), List.of(), "CASH_POSITION_INCONSISTENT")).isPresent();
    }

    @Test void isinCheckDigitIsCheckedForInternalSecurityIds() {
        DqRecord valid = row("valid", SourceId.INT_POS, "POSITION", "A", "ZZ0000000016", null, null, null, null, null, "valid");
        DqRecord invalid = row("invalid", SourceId.INT_POS, "POSITION", "A", "ZZ0000000015", null, null, null, null, null, "invalid");
        assertThat(DqChecks.validIsin(valid.securityId())).isTrue();
        assertThat(find("R1", List.of(valid), List.of(), "ISIN_CHECK_DIGIT")).isEmpty();
        assertThat(find("R1", List.of(invalid), List.of(), "ISIN_CHECK_DIGIT")).isPresent();
    }

    @Test void nonPositivePriceIsWarned() {
        DqRecord positive = withPrice(row("positive", SourceId.INT_TRD, "TRADE_ALLOCATION", "A", "ZZ0000000016", null, null, null, null, null, "p"), "1");
        DqRecord zero = withPrice(row("zero", SourceId.INT_TRD, "TRADE_ALLOCATION", "A", "ZZ0000000016", null, null, null, null, null, "z"), "0");
        assertThat(find("R3", List.of(positive), List.of(), "NON_POSITIVE_PRICE")).isEmpty();
        assertThat(find("R3", List.of(zero), List.of(), "NON_POSITIVE_PRICE")).isPresent();
    }

    private static java.util.Optional<DqResult> find(String type, List<DqRecord> current, List<DqRecord> previous, String code) {
        return DqChecks.evaluate(type, D, current, previous, CALENDAR).stream().filter(result -> result.code().equals(code)).findFirst();
    }

    private static DqRecord row(String id, SourceId source, String type, String account, String security, String opening,
                                String closing, String movementId, String signed, MovementType movementType, String business) {
        return rowAt(id, source, D, type, account, security, opening, closing, movementId, signed, movementType, business);
    }

    private static DqRecord rowAt(String id, SourceId source, LocalDate date, String type, String account, String security,
                                  String opening, String closing, String movementId, String signed,
                                  MovementType movementType, String business) {
        return new DqRecord(id, source, "CREDIT", date, type, account, security, "USD", null, null,
                number(opening), number(closing), movementId, date, number(signed), movementType, null,
                null, null, null, null, null, null, business);
    }

    private static DqRecord withPrice(DqRecord row, String price) {
        return new DqRecord(row.messageId(), row.source(), row.fundId(), row.asOfDate(), row.recordType(), row.accountId(),
                row.securityId(), row.currency(), row.quantity(), number(price), row.openingBalance(), row.closingBalance(),
                row.movementId(), row.valueDate(), row.signedAmount(), row.movementType(), row.reference(), row.tradeId(),
                row.blockId(), row.side(), row.tradeDate(), row.settlementDate(), row.settlementCash(), row.businessJson());
    }

    private static DqRecord trade(String id, String cash) {
        return new DqRecord(id, SourceId.INT_TRD, "CREDIT", D, "TRADE_ALLOCATION", "ACC", null, "USD",
                null, null, null, null, null, null, null, null, null, "T", "B", "BUY", D, D, number(cash), id);
    }

    private static DqRecord settlement(String id, String cash) {
        return new DqRecord(id, SourceId.INT_CASH, "CREDIT", D, "CASH_MOVEMENT", "ACC", null, "USD",
                null, null, null, null, id, D, number(cash), MovementType.TRADE_SETTLEMENT, null, null, null, null,
                null, null, null, id);
    }

    private static BigDecimal number(String value) { return value == null ? null : new BigDecimal(value); }
}
