package dev.closerecon.core.signoff;

import dev.closerecon.core.model.RunStatus;

import java.math.BigDecimal;
import java.util.*;

public final class Close {
    private final CloseKey key;
    private final List<CloseVersion> versions;
    private final List<Supersession> supersessions;

    public Close(CloseKey key, List<CloseVersion> versions, List<Supersession> supersessions) {
        this.key = Objects.requireNonNull(key);
        this.versions = List.copyOf(versions);
        this.supersessions = List.copyOf(supersessions);
    }

    public static Close restore(
            CloseKey key, List<CloseVersion> versions, List<Supersession> supersessions) {
        return new Close(key, versions, supersessions);
    }

    public CloseKey key() {
        return key;
    }

    public List<CloseVersion> versions() {
        return versions;
    }

    public List<Supersession> supersessions() {
        return supersessions;
    }

    public static Outcome open(CloseKey key, String runId) {
        var v = new CloseVersion(1, runId, CloseState.OPEN, false, null, null, null, null);
        var c = new Close(key, List.of(v), List.of());
        return new Outcome(
                c,
                List.of(event(key, 1, null, CloseState.OPEN, Actor.system(), "open")),
                Optional.empty());
    }

    public CloseVersion latest() {
        return versions.stream()
                .max(Comparator.comparingInt(CloseVersion::versionNo))
                .orElseThrow();
    }

    public Optional<CloseVersion> current() {
        var superseded = new HashSet<Integer>();
        supersessions.forEach(s -> superseded.add(s.fromVersion()));
        return versions.stream()
                .filter(v -> v.state() == CloseState.LOCKED && !superseded.contains(v.versionNo()))
                .max(Comparator.comparingInt(CloseVersion::versionNo));
    }

    public boolean isLocked() {
        return current().isPresent() && versions.stream().noneMatch(v -> !v.state().terminal());
    }

    public Outcome handle(Command cmd, GuardFacts facts, BigDecimal thresholdUsd) {
        Objects.requireNonNull(cmd);
        Objects.requireNonNull(cmd.actor());
        Objects.requireNonNull(facts);
        Objects.requireNonNull(thresholdUsd);
        CloseVersion target = cmd.action() == Action.REOPEN ? current().orElse(null) : latest();
        if (!legal(cmd.action(), target))
            refuse(Refusal.ILLEGAL_TRANSITION, List.of(key.toString()));
        if (!roleAllowed(cmd.action(), target, cmd.actor().role()))
            refuse(Refusal.ROLE_NOT_PERMITTED, List.of(key.toString()));
        if (sameUser(cmd.action(), target, cmd.actor().userId()))
            refuse(Refusal.SAME_USER, List.of(key.toString()));
        if (requiresReason(cmd.action()) && blank(cmd.comment()))
            refuse(Refusal.REASON_REQUIRED, List.of(key.toString()));
        if (guarded(cmd.action()) && !facts.pendingInputs().isEmpty())
            refuse(Refusal.PENDING_INPUT, facts.pendingInputs());
        if ((cmd.action() == Action.APPROVE || cmd.action() == Action.LOCK)
                && !Objects.equals(target.runId(), facts.latestCompleteRunId()))
            refuse(
                    Refusal.RUN_NOT_EFFECTIVE,
                    List.of(target.runId(), String.valueOf(facts.latestCompleteRunId())));
        if (guarded(cmd.action())) {
            var missing = CommentaryRule.missing(facts.breaks(), thresholdUsd);
            if (!missing.isEmpty()) refuse(Refusal.COMMENTARY_REQUIRED, missing);
        }
        if (cmd.action() == Action.PREPARE) {
            var failures = new ArrayList<String>();
            if (facts.runStatus() == RunStatus.BLOCKED_INCOMPLETE)
                failures.add("BLOCKED_INCOMPLETE");
            if (facts.blockingDqCount() > 0)
                failures.add("blockingDqCount=" + facts.blockingDqCount());
            facts.openExceptionIds().forEach(id -> failures.add("openException=" + id));
            if (!failures.isEmpty()) refuse(Refusal.GUARD_FAILED, failures);
        }
        return apply(cmd, target);
    }

    public Outcome onNewRun(String runId) {
        var currentLatest = latest();
        if (currentLatest.state().terminal()) return new Outcome(this, List.of(), Optional.empty());
        var stale =
                withState(
                        currentLatest,
                        CloseState.STALE,
                        currentLatest.preparer(),
                        currentLatest.reviewer(),
                        currentLatest.approver());
        var newv =
                new CloseVersion(
                        maxVersion() + 1,
                        runId,
                        CloseState.OPEN,
                        stale.reopen(),
                        stale.reopenReason(),
                        null,
                        null,
                        null);
        var vs = new ArrayList<>(versions);
        replace(vs, stale);
        vs.add(newv);
        var next = new Close(key, vs, supersessions);
        var ev =
                List.of(
                        event(
                                key,
                                stale.versionNo(),
                                currentLatest.state(),
                                CloseState.STALE,
                                Actor.system(),
                                "new run " + runId),
                        event(
                                key,
                                newv.versionNo(),
                                null,
                                CloseState.OPEN,
                                Actor.system(),
                                "new run " + runId));
        return new Outcome(next, ev, Optional.empty());
    }

    private Outcome apply(Command cmd, CloseVersion old) {
        var vs = new ArrayList<>(versions);
        var ss = new ArrayList<>(supersessions);
        var events = new ArrayList<TransitionEvent>();
        var actor = cmd.actor();
        Optional<Supersession> sup = Optional.empty();
        switch (cmd.action()) {
            case REOPEN -> {
                int n = maxVersion() + 1;
                var v =
                        new CloseVersion(
                                n,
                                Objects.requireNonNull(cmd.newRunId(), "newRunId"),
                                CloseState.OPEN,
                                true,
                                cmd.comment(),
                                null,
                                null,
                                null);
                vs.add(v);
                events.add(event(key, n, null, CloseState.OPEN, actor, cmd.comment()));
            }
            case PREPARE -> {
                var v =
                        withState(
                                old,
                                CloseState.PREPARED,
                                actor.userId(),
                                old.reviewer(),
                                old.approver());
                replace(vs, v);
                events.add(event(key, v.versionNo(), old.state(), v.state(), actor, cmd.comment()));
            }
            case REVIEW -> {
                var v =
                        withState(
                                old,
                                CloseState.REVIEWED,
                                old.preparer(),
                                actor.userId(),
                                old.approver());
                replace(vs, v);
                events.add(event(key, v.versionNo(), old.state(), v.state(), actor, cmd.comment()));
            }
            case REJECT -> {
                var v = withState(old, CloseState.OPEN, null, null, old.approver());
                replace(vs, v);
                events.add(event(key, v.versionNo(), old.state(), v.state(), actor, cmd.comment()));
            }
            case APPROVE -> {
                var approved =
                        withState(
                                old,
                                CloseState.APPROVED,
                                old.preparer(),
                                old.reviewer(),
                                actor.userId());
                replace(vs, approved);
                events.add(
                        event(
                                key,
                                old.versionNo(),
                                CloseState.REVIEWED,
                                CloseState.APPROVED,
                                actor,
                                cmd.comment()));
                var locked =
                        withState(
                                approved,
                                CloseState.LOCKED,
                                approved.preparer(),
                                approved.reviewer(),
                                approved.approver());
                replace(vs, locked);
                events.add(
                        event(
                                key,
                                old.versionNo(),
                                CloseState.APPROVED,
                                CloseState.LOCKED,
                                Actor.system(),
                                "approved and locked"));
                sup = addSupersession(locked, ss, actor.userId());
            }
            case LOCK -> {
                var locked =
                        withState(
                                old,
                                CloseState.LOCKED,
                                old.preparer(),
                                old.reviewer(),
                                old.approver());
                replace(vs, locked);
                events.add(
                        event(
                                key,
                                old.versionNo(),
                                old.state(),
                                locked.state(),
                                actor,
                                cmd.comment()));
                sup = addSupersession(locked, ss, actor.userId());
            }
            case MARK_STALE -> {
                var v =
                        withState(
                                old,
                                CloseState.STALE,
                                old.preparer(),
                                old.reviewer(),
                                old.approver());
                replace(vs, v);
                events.add(event(key, v.versionNo(), old.state(), v.state(), actor, cmd.comment()));
            }
            case ABANDON_REOPEN -> {
                var v =
                        withState(
                                old,
                                CloseState.ABANDONED,
                                old.preparer(),
                                old.reviewer(),
                                old.approver());
                replace(vs, v);
                events.add(event(key, v.versionNo(), old.state(), v.state(), actor, cmd.comment()));
            }
        }
        return new Outcome(new Close(key, vs, ss), events, sup);
    }

    private Optional<Supersession> addSupersession(
            CloseVersion locked, List<Supersession> ss, String actor) {
        if (!locked.reopen()) return Optional.empty();
        var previous = current().orElse(null);
        if (previous == null || previous.versionNo() == locked.versionNo()) return Optional.empty();
        var s =
                new Supersession(
                        previous.versionNo(), locked.versionNo(), locked.reopenReason(), actor);
        ss.add(s);
        return Optional.of(s);
    }

    private boolean legal(Action a, CloseVersion v) {
        if (a == Action.REOPEN)
            return v != null
                    && v.state() == CloseState.LOCKED
                    && versions.stream().noneMatch(x -> !x.state().terminal());
        if (v == null) return false;
        return switch (a) {
            case PREPARE -> v.state() == CloseState.OPEN;
            case REVIEW -> v.state() == CloseState.PREPARED;
            case REJECT -> v.state() == CloseState.PREPARED || v.state() == CloseState.REVIEWED;
            case APPROVE -> v.state() == CloseState.REVIEWED;
            case LOCK -> v.state() == CloseState.APPROVED;
            case MARK_STALE ->
                    v.state() == CloseState.OPEN
                            || v.state() == CloseState.PREPARED
                            || v.state() == CloseState.REVIEWED;
            case ABANDON_REOPEN ->
                    v.reopen()
                            && (v.state() == CloseState.OPEN
                                    || v.state() == CloseState.PREPARED
                                    || v.state() == CloseState.REVIEWED);
            case REOPEN -> false;
        };
    }

    private boolean roleAllowed(Action a, CloseVersion v, Role r) {
        return switch (a) {
            case PREPARE -> r == Role.PREPARER;
            case REVIEW -> r == Role.REVIEWER;
            case REJECT ->
                    (v.state() == CloseState.PREPARED && r == Role.REVIEWER)
                            || (v.state() == CloseState.REVIEWED && r == Role.APPROVER);
            case APPROVE -> r == Role.APPROVER;
            case LOCK, MARK_STALE -> r == Role.SYSTEM;
            case ABANDON_REOPEN, REOPEN -> r == Role.APPROVER;
        };
    }

    private boolean sameUser(Action a, CloseVersion v, String user) {
        return switch (a) {
            case REVIEW -> Objects.equals(user, v.preparer());
            case REJECT ->
                    v.state() == CloseState.PREPARED
                            ? Objects.equals(user, v.preparer())
                            : Objects.equals(user, v.preparer())
                                    || Objects.equals(user, v.reviewer());
            case APPROVE ->
                    Objects.equals(user, v.preparer()) || Objects.equals(user, v.reviewer());
            default -> false;
        };
    }

    private static boolean requiresReason(Action a) {
        return a == Action.REJECT || a == Action.ABANDON_REOPEN || a == Action.REOPEN;
    }

    private static boolean guarded(Action a) {
        return a == Action.PREPARE || a == Action.REVIEW || a == Action.APPROVE || a == Action.LOCK;
    }

    private int maxVersion() {
        return versions.stream().mapToInt(CloseVersion::versionNo).max().orElse(0);
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static void refuse(Refusal r, List<String> d) {
        throw new SignOffRefused(r, d);
    }

    private static CloseVersion withState(
            CloseVersion v, CloseState state, String prep, String rev, String appr) {
        return new CloseVersion(
                v.versionNo(), v.runId(), state, v.reopen(), v.reopenReason(), prep, rev, appr);
    }

    private static void replace(List<CloseVersion> vs, CloseVersion v) {
        for (int i = 0; i < vs.size(); i++)
            if (vs.get(i).versionNo() == v.versionNo()) {
                vs.set(i, v);
                return;
            }
        throw new IllegalStateException("version missing");
    }

    private static TransitionEvent event(
            CloseKey key, int n, CloseState from, CloseState to, Actor a, String comment) {
        return new TransitionEvent(key, n, from, to, a.userId(), a.role(), comment);
    }
}
