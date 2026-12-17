package dev.closerecon.core.model;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record BatchManifest(
    UUID batchId,
    SourceId source,
    String fundId,
    LocalDate asOfDate,
    int batchSeq,
    BatchKind batchKind,
    long recordCount,
    String contentHash,
    int schemaVersion,
    Instant producedAt) {}
