package dev.closerecon.core.ageing;

import dev.closerecon.core.model.RunStatus;

import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;

public final class EffectiveRuns {
    private EffectiveRuns() {}

    public static SortedMap<LocalDate, RunView> select(
            Collection<RunView> runs, Map<LocalDate, String> lockedRunIdByDate) {
        var byDate = runs.stream().collect(Collectors.groupingBy(RunView::asOfDate));
        var result = new TreeMap<LocalDate, RunView>();
        for (var entry : byDate.entrySet()) {
            String lockedId = lockedRunIdByDate.get(entry.getKey());
            RunView chosen =
                    lockedId == null
                            ? entry.getValue().stream()
                                    .filter(r -> r.status() == RunStatus.COMPLETE)
                                    .max(Comparator.comparingLong(RunView::runSeq))
                                    .orElse(null)
                            : entry.getValue().stream()
                                    .filter(r -> r.runId().equals(lockedId))
                                    .max(Comparator.comparingLong(RunView::runSeq))
                                    .orElse(null);
            if (chosen != null) result.put(entry.getKey(), chosen);
        }
        return Collections.unmodifiableSortedMap(result);
    }
}
