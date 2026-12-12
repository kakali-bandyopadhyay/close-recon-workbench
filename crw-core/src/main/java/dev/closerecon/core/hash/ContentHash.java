package dev.closerecon.core.hash;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

public final class ContentHash {
    private ContentHash() { }
    public static String sha256(String text) { return sha256(text.getBytes(StandardCharsets.UTF_8)); }
    public static String sha256(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 unavailable", e); }
    }
    public static String payload(String payloadJson) {
        return sha256(CanonicalJson.canonicalize(payloadJson == null || "null".equals(payloadJson) ? "{}" : payloadJson));
    }
    public static String batch(List<MessageDigestRow> rows) {
        String joined = rows.stream().sorted(java.util.Comparator.comparing(MessageDigestRow::messageId))
                .map(row -> row.messageId() + ":" + row.payloadSha256() + "\n").collect(java.util.stream.Collectors.joining());
        return sha256(joined);
    }
    public record MessageDigestRow(String messageId, String payloadSha256) { }
}
