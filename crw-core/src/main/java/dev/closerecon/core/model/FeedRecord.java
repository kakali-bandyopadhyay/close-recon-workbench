package dev.closerecon.core.model;

import java.time.LocalDate;
import java.util.UUID;

public record FeedRecord(
    MessageIdentity identity,
    SourceId source,
    String fundId,
    LocalDate asOfDate,
    String recordType,
    String accountId,
    String securityId,
    String currency,
    String rawPayload,
    UUID batchId) {}
