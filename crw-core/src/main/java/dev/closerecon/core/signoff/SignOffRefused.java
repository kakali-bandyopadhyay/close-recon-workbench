package dev.closerecon.core.signoff;

import java.util.List;

public final class SignOffRefused extends RuntimeException {
    private final Refusal refusal;
    private final List<String> details;

    public SignOffRefused(Refusal refusal, List<String> details) {
        super(refusal + ": " + String.join(", ", details));
        this.refusal = refusal;
        this.details = List.copyOf(details);
    }

    public Refusal refusal() {
        return refusal;
    }

    public List<String> details() {
        return details;
    }
}
