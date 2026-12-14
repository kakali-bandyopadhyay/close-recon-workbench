package dev.closerecon.core.signoff;

import dev.closerecon.core.model.RunStatus;

import java.util.List;

public record GuardFacts(
        RunStatus runStatus,
        String latestCompleteRunId,
        List<String> pendingInputs,
        int blockingDqCount,
        List<GuardBreak> breaks,
        List<String> openExceptionIds) {
    public GuardFacts {
        pendingInputs = List.copyOf(pendingInputs);
        breaks = List.copyOf(breaks);
        openExceptionIds = List.copyOf(openExceptionIds);
    }

    public static GuardFacts clear(String runId) {
        return new GuardFacts(RunStatus.COMPLETE, runId, List.of(), 0, List.of(), List.of());
    }
}
