package dev.closerecon.core.signoff;

public record Supersession(int fromVersion, int toVersion, String reason, String actor) {}
