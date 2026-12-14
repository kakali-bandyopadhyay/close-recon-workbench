package dev.closerecon.core.signoff;

public record TransitionEvent(
        CloseKey key,
        int versionNo,
        CloseState from,
        CloseState to,
        String actor,
        Role role,
        String comment) {}
