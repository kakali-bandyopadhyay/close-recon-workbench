package dev.closerecon.core.ageing;

import dev.closerecon.core.model.RunStatus;

import java.time.LocalDate;
import java.util.Set;

public record RunView(
        String runId, LocalDate asOfDate, long runSeq, RunStatus status, Set<String> breakKeys) {
    public RunView {
        breakKeys = Set.copyOf(breakKeys);
    }
}
