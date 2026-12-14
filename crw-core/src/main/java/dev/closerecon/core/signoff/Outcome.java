package dev.closerecon.core.signoff;

import java.util.List;
import java.util.Optional;

public record Outcome(
        Close close, List<TransitionEvent> events, Optional<Supersession> supersession) {
    public Outcome {
        events = List.copyOf(events);
        supersession = supersession == null ? Optional.empty() : supersession;
    }
}
