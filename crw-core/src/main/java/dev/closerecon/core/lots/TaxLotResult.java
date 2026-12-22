package dev.closerecon.core.lots;

import dev.closerecon.core.match.BookBreak;
import dev.closerecon.core.match.Match;
import java.util.List;

public record TaxLotResult(
        List<Match> matches, List<BookBreak> breaks, List<ReliefWarning> warnings) {
    public TaxLotResult {
        matches = List.copyOf(matches);
        breaks = breaks.stream().sorted(BookBreak.ORDER).toList();
        warnings = List.copyOf(warnings);
    }
}
