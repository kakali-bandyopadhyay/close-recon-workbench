package dev.closerecon.service.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;
import java.util.UUID;

public final class IngestMessages {
    private IngestMessages() { }
    public record Feed(
            @NotNull Integer schema_version,
            @NotNull UUID message_id,
            @NotBlank String source_id,
            @NotBlank String record_type,
            @NotBlank String fund_id,
            @NotBlank String as_of_date,
            @NotNull UUID batch_id,
            String action,
            UUID corrects,
            @NotNull Instant produced_at,
            JsonNode payload) { }
    public record Manifest(
            @NotNull Integer schema_version,
            @NotNull UUID batch_id,
            @NotBlank String source_id,
            @NotBlank String fund_id,
            @NotBlank String as_of_date,
            @NotNull Integer batch_seq,
            @NotBlank String batch_kind,
            @NotNull Long record_count,
            @NotBlank String content_hash,
            @NotNull Instant produced_at) { }
}
