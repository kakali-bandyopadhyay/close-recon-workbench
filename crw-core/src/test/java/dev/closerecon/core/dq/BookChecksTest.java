package dev.closerecon.core.dq;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class BookChecksTest {
    private static final LocalDate DAY = LocalDate.of(2026, 12, 23);
    private FeedRecord feed(String type, String id) {
        return new FeedRecord(new MessageIdentity(UUID.randomUUID(), null, CorrectionAction.ADD, "a".repeat(64)),
                SourceId.INT_IBOR, "F", DAY, type, "A", "S", "USD", "{}", UUID.randomUUID());
    }
    private LotRecord lot(String id, long seq, String open, String remaining, String cost, String relieved) {
        return new LotRecord(feed("IBOR_LOT", id), id, LocalDate.parse(open), Instant.parse(open + "T12:00:00Z"),
                seq, new BigDecimal("100"), new BigDecimal(cost), new BigDecimal(remaining),
                new BigDecimal(relieved), LotStatus.OPEN);
    }
    private PositionRecord position(String qty) { return new PositionRecord(feed("POSITION", "P"), new BigDecimal(qty), BigDecimal.TEN); }

    @Test void q01LotsAgreeWithPosition() {
        assertThat(BookChecks.lotPositionIntegrity("IBOR", List.of(lot("L1", 1, "2026-10-01", "60", "2", "0"),
                lot("L2", 2, "2026-10-02", "40", "2", "0")), List.of(position("100")))).isEmpty();
    }
    @Test void q02AndQ03OpenLotsWithoutPositionFail() {
        assertThat(BookChecks.lotPositionIntegrity("IBOR", List.of(lot("L1", 1, "2026-10-01", "100", "2", "0")), List.of())).isNotEmpty();
    }
    @Test void q03AborLotWithoutAborPositionFails() {
        FeedRecord source = new FeedRecord(
                new MessageIdentity(UUID.randomUUID(), null, CorrectionAction.ADD, "a".repeat(64)),
                SourceId.ABOR, "F", DAY, "ABOR_LOT", "A", "S", "USD", "{}", UUID.randomUUID());
        LotRecord aborLot = new LotRecord(source, "A-L1", LocalDate.parse("2026-10-01"),
                Instant.parse("2026-10-01T12:00:00Z"), 1, new BigDecimal("100"), new BigDecimal("2"),
                new BigDecimal("100"), BigDecimal.ZERO, LotStatus.OPEN);
        assertThat(BookChecks.aborLotPositionIntegrity(List.of(aborLot), List.of()))
                .extracting(DqResult::code).containsExactly("LOT_POSITION_INTEGRITY");
        assertThat(BookChecks.aborLotPositionIntegrity(List.of(aborLot), List.of()))
                .extracting(DqResult::severity).containsExactly(DqSeverity.BLOCKING);
    }
    @Test void q04AndQ05PositionWithoutLotsUsesZero() {
        assertThat(BookChecks.lotPositionIntegrity("ABOR", List.of(), List.of(position("100")))).isNotEmpty();
        assertThat(BookChecks.lotPositionIntegrity("ABOR", List.of(), List.of(position("0")))).isEmpty();
    }
    @Test void q06AndQ07OpenInvariantChecksRemainingAndCost() {
        assertThat(BookChecks.lotOpenInvariant("IBOR", List.of(lot("L1", 1, "2026-10-01", "120", "2", "0")), DAY)).isNotEmpty();
        assertThat(BookChecks.lotOpenInvariant("IBOR", List.of(lot("L1", 1, "2026-10-01", "10", "0", "0")), DAY)).isNotEmpty();
    }
    @Test void q08AndQ09SequenceMustBeUniqueAndChronological() {
        assertThat(BookChecks.lotSequenceInvalid("IBOR", List.of(lot("L1", 1, "2026-10-01", "10", "2", "0"),
                lot("L2", 1, "2026-10-02", "10", "2", "0")))).isNotEmpty();
        assertThat(BookChecks.lotSequenceInvalid("IBOR", List.of(lot("L1", 1, "2026-10-15", "10", "2", "0"),
                lot("L2", 2, "2026-10-01", "10", "2", "0")))).isNotEmpty();
    }
    @Test void q10DuplicateLotIdIsInvalid() {
        assertThat(BookChecks.lotSequenceInvalid("IBOR", List.of(lot("L1", 1, "2026-10-01", "10", "2", "0"),
                lot("L1", 2, "2026-10-02", "10", "2", "0")))).isNotEmpty();
    }
    @Test void sequenceChecksSameDayTimesAndDuplicateIdsAcrossBuckets() {
        LotRecord later = new LotRecord(feed("IBOR_LOT", "L1"), "L1", DAY.minusDays(1),
                Instant.parse("2026-12-22T15:00:00Z"), 1, BigDecimal.TEN, BigDecimal.ONE,
                BigDecimal.TEN, BigDecimal.ZERO, LotStatus.OPEN);
        LotRecord earlier = new LotRecord(feed("IBOR_LOT", "L2"), "L2", DAY.minusDays(1),
                Instant.parse("2026-12-22T10:00:00Z"), 2, BigDecimal.TEN, BigDecimal.ONE,
                BigDecimal.TEN, BigDecimal.ZERO, LotStatus.OPEN);
        assertThat(BookChecks.lotSequenceInvalid("IBOR", List.of(later, earlier))).isNotEmpty();
        LotRecord otherBucketDuplicateId = new LotRecord(new FeedRecord(
                new MessageIdentity(UUID.randomUUID(), null, CorrectionAction.ADD, "b".repeat(64)),
                SourceId.INT_IBOR, "F", DAY, "IBOR_LOT", "OTHER", "OTHER", "USD", "{}", UUID.randomUUID()),
                "L1", DAY.minusDays(1), null, 3, BigDecimal.TEN, BigDecimal.ONE,
                BigDecimal.TEN, BigDecimal.ZERO, LotStatus.OPEN);
        assertThat(BookChecks.lotSequenceInvalid("IBOR", List.of(later, otherBucketDuplicateId))).isNotEmpty();
        assertThat(BookChecks.excludedR5DuplicateLotBuckets(List.of(later, otherBucketDuplicateId)))
                .containsExactly("A|S|USD", "OTHER|OTHER|USD");
    }
    @Test void q11ReliefSumMismatchWarns() {
        TradeRecord sell = new TradeRecord(feed("TRADE_ALLOCATION", "T"), "T", null, "SELL", DAY, DAY,
                new BigDecimal("60"), BigDecimal.TEN, BigDecimal.ZERO);
        assertThat(BookChecks.lotReliefSum(List.of(lot("L1", 1, "2026-10-01", "100", "2", "50")), List.of(sell)))
                .extracting(DqResult::code).containsExactly("LOT_RELIEF_SUM");
    }
    @Test void q12DuplicateValuationKeyIsListed() {
        IborValuationRecord one = new IborValuationRecord(feed("IBOR_VALUATION", "V1"), BigDecimal.ONE, "x", null, BigDecimal.ONE, BigDecimal.ZERO, null);
        IborValuationRecord two = new IborValuationRecord(feed("IBOR_VALUATION", "V2"), BigDecimal.ONE, "x", null, BigDecimal.ONE, BigDecimal.ZERO, null);
        assertThat(BookChecks.duplicateIborValuationKeys(List.of(one, two))).hasSize(1);
        assertThat(BookChecks.r4KeyDuplicate(List.of(position("1")), List.of(one), List.of())).isEmpty();
        assertThat(BookChecks.r4KeyDuplicate(List.of(), List.of(one, two), List.of()))
                .extracting(DqResult::code).containsExactly("R4_KEY_DUPLICATE");
    }
    @Test void q13OrphanValuationWarns() {
        IborValuationRecord one = new IborValuationRecord(feed("IBOR_VALUATION", "V1"), BigDecimal.ONE, "x", null, BigDecimal.ONE, BigDecimal.ZERO, null);
        assertThat(BookChecks.iborValuationOrphan(List.of(one), List.of())).extracting(DqResult::code).containsExactly("IBOR_VALUATION_ORPHAN");
    }
    @Test void q13ValuationInDifferentCurrencyIsOrphan() {
        FeedRecord valuationFeed = feed("IBOR_VALUATION", "V1");
        valuationFeed = new FeedRecord(valuationFeed.identity(), valuationFeed.source(), valuationFeed.fundId(),
                valuationFeed.asOfDate(), valuationFeed.recordType(), valuationFeed.accountId(),
                valuationFeed.securityId(), "EUR", valuationFeed.rawPayload(), valuationFeed.batchId());
        IborValuationRecord valuation = new IborValuationRecord(valuationFeed, BigDecimal.ONE, "x", null,
                BigDecimal.ONE, BigDecimal.ZERO, null);
        assertThat(BookChecks.iborValuationOrphan(List.of(valuation), List.of(position("1"))))
                .extracting(DqResult::code).containsExactly("IBOR_VALUATION_ORPHAN");
    }
    @Test void q14MissingTermsBlocksBondAccrual() {
        IborValuationRecord one = new IborValuationRecord(feed("IBOR_VALUATION", "V1"), BigDecimal.ONE, "x", null, BigDecimal.ONE, BigDecimal.ONE, "30/360");
        assertThat(BookChecks.missingSecurityTerms(List.of(one), Set.of("S"), Set.of())).extracting(DqResult::code)
                .containsExactly("MISSING_SECURITY_TERMS");
        AborPositionRecord abor = new AborPositionRecord(feed("ABOR_POSITION", "A1"), BigDecimal.ONE,
                BigDecimal.ONE, BigDecimal.TEN, "x", null, BigDecimal.ONE, BigDecimal.ONE, "30/360");
        assertThat(BookChecks.missingSecurityTermsForAbor(List.of(abor), Set.of("S"), Set.of()))
                .extracting(DqResult::code).containsExactly("MISSING_SECURITY_TERMS");
    }
}
