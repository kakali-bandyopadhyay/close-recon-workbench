package dev.closerecon.core.match;

import dev.closerecon.core.model.ReconType;

import java.time.LocalDate;
import java.util.List;

public record MatchInput(
        ReconType type,
        String fundId,
        LocalDate asOfDate,
        List<MatchRecord> internal,
        List<MatchRecord> external,
        List<Break> r2bBreaks) {
    public MatchInput {
        internal = List.copyOf(internal);
        external = List.copyOf(external);
        r2bBreaks = List.copyOf(r2bBreaks);
    }
}
