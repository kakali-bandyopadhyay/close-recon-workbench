package dev.closerecon.core.valuation;

import dev.closerecon.core.match.BookBreak;
import dev.closerecon.core.match.Match;
import java.util.List;

public record PositionValuationResult(
        List<Match> matches, List<BookBreak> breaks, List<ValuationBridge> bridges) {
    public PositionValuationResult {
        matches = List.copyOf(matches);
        breaks = breaks.stream().sorted(BookBreak.ORDER).toList();
        bridges = List.copyOf(bridges);
    }
}
