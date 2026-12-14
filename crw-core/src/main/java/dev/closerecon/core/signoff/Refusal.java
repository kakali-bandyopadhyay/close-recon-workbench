package dev.closerecon.core.signoff;

public enum Refusal {
    ILLEGAL_TRANSITION(409),
    ROLE_NOT_PERMITTED(403),
    SAME_USER(422),
    REASON_REQUIRED(422),
    PENDING_INPUT(422),
    RUN_NOT_EFFECTIVE(409),
    COMMENTARY_REQUIRED(422),
    GUARD_FAILED(422);
    private final int httpStatus;

    Refusal(int status) {
        httpStatus = status;
    }

    public int httpStatus() {
        return httpStatus;
    }
}
