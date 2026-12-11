package dev.closerecon.core.model;
import java.time.Instant;
public record ReferenceSnapshot(String id, String kind, String canonicalContent, Instant loadedAt) { }
