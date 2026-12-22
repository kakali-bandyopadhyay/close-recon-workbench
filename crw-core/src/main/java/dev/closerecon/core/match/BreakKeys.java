package dev.closerecon.core.match;

import dev.closerecon.core.model.ReconType;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class BreakKeys {
    private BreakKeys() {}

    public static String of(
            ReconType type,
            String fund,
            String account,
            String securityOrRef,
            ReasonFamily family) {
        return of(type, fund, account, securityOrRef, family, "");
    }

    public static String detailIdentity(
            ReconType type, List<String> internalIds, List<String> externalIds) {
        if (type != ReconType.R5) return "";
        return Stream.concat(internalIds.stream().sorted(), externalIds.stream().sorted())
                .collect(Collectors.joining("|"));
    }

    public static String of(
            ReconType type, String fund, String account, String securityOrRef,
            ReasonFamily family, String detailIdentity) {
        String t =
                switch (type) {
                    case R2A -> "R2a";
                    case R2B -> "R2b";
                    default -> type.name();
                };
        String input = t + "|" + fund + "|" + account + "|" + securityOrRef + "|" + family.name();
        if (detailIdentity != null && !detailIdentity.isBlank()) input += "|" + detailIdentity;
        try {
            byte[] digest =
                    MessageDigest.getInstance("SHA-256")
                            .digest(input.getBytes(StandardCharsets.UTF_8));
            var out = new StringBuilder(64);
            for (byte b : digest) out.append(String.format("%02x", b & 0xff));
            return out.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
