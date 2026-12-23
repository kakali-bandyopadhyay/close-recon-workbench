package dev.closerecon.service.runs;

import static org.assertj.core.api.Assertions.assertThat;

import dev.closerecon.core.model.CorrectionAction;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.MessageIdentity;
import dev.closerecon.core.model.SourceId;
import dev.closerecon.core.model.TradeRecord;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class BookRunServiceTest {
  @Test
  void excludedR5BucketAlsoDropsItsSellTrades() {
    TradeRecord excludedSell = trade("SELL", "A", "SEC1");
    TradeRecord excludedBuy = trade("BUY", "A", "SEC1");
    TradeRecord otherSell = trade("SELL", "A", "SEC2");

    List<TradeRecord> result = BookRunService.filterExcludedBucketSells(
        List.of(excludedSell, excludedBuy, otherSell), Set.of("A|SEC1|USD"));

    assertThat(result).containsExactly(excludedBuy, otherSell);
  }

  private TradeRecord trade(String side, String account, String security) {
    var identity = new MessageIdentity(UUID.randomUUID(), null, CorrectionAction.ADD, "a".repeat(64));
    var feed = new FeedRecord(identity, SourceId.INT_TRD, "F", LocalDate.parse("2026-12-24"),
        "TRADE_ALLOCATION", account, security, "USD", "{}", UUID.randomUUID());
    return new TradeRecord(feed, UUID.randomUUID().toString(), "B", side, LocalDate.parse("2026-12-24"),
        LocalDate.parse("2026-12-26"), BigDecimal.ONE, BigDecimal.ONE, BigDecimal.ONE);
  }
}
