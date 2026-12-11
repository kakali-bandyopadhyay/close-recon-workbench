package dev.closerecon.core.model;
import java.util.UUID;
public record MessageIdentity(UUID messageId, UUID corrects, CorrectionAction action, String payloadSha256) { }
