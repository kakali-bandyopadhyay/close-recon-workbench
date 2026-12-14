package dev.closerecon.core.match;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

public record Match(
        PassLabel pass,
        List<String> internalIds,
        List<String> externalIds,
        BigDecimal score,
        Set<String> warnings) {
    public Match {
        internalIds = internalIds.stream().sorted().toList();
        externalIds = externalIds.stream().sorted().toList();
        warnings = Set.copyOf(warnings);
    }
}
