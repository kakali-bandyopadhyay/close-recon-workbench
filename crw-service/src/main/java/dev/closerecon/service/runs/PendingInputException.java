package dev.closerecon.service.runs;

import java.util.List;

public final class PendingInputException extends RuntimeException {
    private final List<String> pendingInputReasons;
    public PendingInputException(List<String> pendingInputReasons) {
        super("Required reconciliation inputs are incomplete");
        this.pendingInputReasons = List.copyOf(pendingInputReasons);
    }
    public List<String> pendingInputReasons() { return pendingInputReasons; }
}
