package dev.closerecon.core.signoff;

public record PostCloseException(
        String id,
        CloseKey origin,
        int originVersion,
        ExceptionStatus status,
        Integer reopenVersion,
        CloseKey assignedTo) {
    public PostCloseException dispose(Disposition d, Actor approver, Integer reopenVersion) {
        if (approver.role() != Role.APPROVER)
            throw new SignOffRefused(Refusal.ROLE_NOT_PERMITTED, java.util.List.of(id));
        if (status != ExceptionStatus.OPEN)
            throw new IllegalStateException("exception is not open");
        if (d == Disposition.ACCEPT_NEXT_DAY)
            return new PostCloseException(
                    id, origin, originVersion, ExceptionStatus.RESOLVED, null, assignedTo);
        if (reopenVersion == null) throw new IllegalArgumentException("reopenVersion required");
        return new PostCloseException(
                id,
                origin,
                originVersion,
                ExceptionStatus.REOPEN_PENDING,
                reopenVersion,
                assignedTo);
    }

    public PostCloseException onReopenLocked() {
        if (status != ExceptionStatus.REOPEN_PENDING)
            throw new IllegalStateException("exception is not reopen-pending");
        return new PostCloseException(
                id,
                origin,
                originVersion,
                ExceptionStatus.RESOLVED_BY_REOPEN,
                reopenVersion,
                assignedTo);
    }

    public PostCloseException onReopenAbandoned(CloseKey reassignedTo) {
        if (status != ExceptionStatus.REOPEN_PENDING)
            throw new IllegalStateException("exception is not reopen-pending");
        return new PostCloseException(
                id, origin, originVersion, ExceptionStatus.OPEN, null, reassignedTo);
    }

    public boolean blocksPrepare() {
        return status == ExceptionStatus.OPEN;
    }
}
