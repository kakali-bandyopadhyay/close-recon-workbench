package dev.closerecon.core.signoff;

public record CloseVersion(
        int versionNo,
        String runId,
        CloseState state,
        boolean reopen,
        String reopenReason,
        String preparer,
        String reviewer,
        String approver) {}
