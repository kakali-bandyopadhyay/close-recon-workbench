package dev.closerecon.core.signoff;

public record Command(Action action, Actor actor, String comment, String newRunId) {}
