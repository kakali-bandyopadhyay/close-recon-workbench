package dev.closerecon.core.signoff;

public enum CloseState {
    OPEN,
    PREPARED,
    REVIEWED,
    APPROVED,
    LOCKED,
    STALE,
    ABANDONED;

    public boolean terminal() {
        return this == LOCKED || this == STALE || this == ABANDONED;
    }
}
