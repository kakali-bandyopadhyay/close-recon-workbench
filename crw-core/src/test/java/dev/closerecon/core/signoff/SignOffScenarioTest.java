package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.*;
import static org.assertj.core.api.Assertions.tuple;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.Test;

import java.math.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;

class SignOffScenarioTest {
    static final BigDecimal THRESHOLD = BigDecimal.valueOf(1000);
    static final LocalDate D = LocalDate.of(2026, 12, 23),
            D2 = LocalDate.of(2026, 12, 24),
            D3 = LocalDate.of(2026, 12, 28);

    static CloseKey key(LocalDate d) {
        return new CloseKey("EQUITY_LS", ReconType.R1, d);
    }

    static Command c(Action a, String user, Role role, String comment, String run) {
        return new Command(a, new Actor(user, role), comment, run);
    }

    static Outcome apply(Close x, Action a, String user, Role role, String comment, String newRun) {
        String run = a == Action.REOPEN ? x.current().orElseThrow().runId() : x.latest().runId();
        return x.handle(c(a, user, role, comment, newRun), GuardFacts.clear(run), THRESHOLD);
    }

    static Close approveCycle(Close x, String suffix) {
        x = apply(x, Action.PREPARE, "prep-" + suffix, Role.PREPARER, "prepared", null).close();
        x = apply(x, Action.REVIEW, "review-" + suffix, Role.REVIEWER, "reviewed", null).close();
        return apply(x, Action.APPROVE, "approve-" + suffix, Role.APPROVER, "approved", null)
                .close();
    }

    @Test
    void scenarioALateBatchStalesThenReopensAndSupersedes() {
        var events = new ArrayList<TransitionEvent>();
        var opened = Close.open(key(D), "r1");
        events.addAll(opened.events());
        Close x = opened.close();
        var out = apply(x, Action.PREPARE, "prep-1", Role.PREPARER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.REVIEW, "review-1", Role.REVIEWER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        Close beforePending = x;
        var pending =
                new GuardFacts(
                        dev.closerecon.core.model.RunStatus.COMPLETE,
                        "r1",
                        List.of("CUST_A batch 2"),
                        0,
                        List.of(),
                        List.of());
        assertThatThrownBy(
                        () ->
                                beforePending.handle(
                                        c(Action.APPROVE, "approve-1", Role.APPROVER, "ok", null),
                                        pending,
                                        THRESHOLD))
                .isInstanceOfSatisfying(
                        SignOffRefused.class,
                        e -> assertThat(e.refusal()).isEqualTo(Refusal.PENDING_INPUT));
        var stale = x.onNewRun("r2");
        events.addAll(stale.events());
        x = stale.close();
        assertThat(x.versions().get(0).state()).isEqualTo(CloseState.STALE);
        Close staleClose = x;
        assertThatThrownBy(
                        () ->
                                apply(
                                        staleClose,
                                        Action.APPROVE,
                                        "approve-old",
                                        Role.APPROVER,
                                        "ok",
                                        null))
                .isInstanceOfSatisfying(
                        SignOffRefused.class,
                        e -> assertThat(e.refusal()).isEqualTo(Refusal.ILLEGAL_TRANSITION));
        out = apply(x, Action.PREPARE, "prep-2", Role.PREPARER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.REVIEW, "review-2", Role.REVIEWER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.APPROVE, "approve-2", Role.APPROVER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        assertThat(out.supersession()).isEmpty();
        CloseVersion v2 = x.latest();
        var exception =
                new PostCloseException("EX-late", key(D), 2, ExceptionStatus.OPEN, null, null)
                        .dispose(Disposition.REOPEN, new Actor("approver-late", Role.APPROVER), 3);
        out = apply(x, Action.REOPEN, "approver-late", Role.APPROVER, "late batch", "r3");
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.PREPARE, "prep-3", Role.PREPARER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.REVIEW, "review-3", Role.REVIEWER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        out = apply(x, Action.APPROVE, "approve-3", Role.APPROVER, "ok", null);
        events.addAll(out.events());
        x = out.close();
        assertThat(out.supersession()).contains(new Supersession(2, 3, "late batch", "approve-3"));
        assertThat(x.current().orElseThrow().versionNo()).isEqualTo(3);
        assertThat(x.versions().get(1)).isEqualTo(v2);
        assertThat(exception.onReopenLocked().status())
                .isEqualTo(ExceptionStatus.RESOLVED_BY_REOPEN);
        assertThat(events)
                .extracting(
                        TransitionEvent::versionNo,
                        TransitionEvent::from,
                        TransitionEvent::to,
                        TransitionEvent::role)
                .containsExactly(
                        tuple(1, null, CloseState.OPEN, Role.SYSTEM),
                        tuple(1, CloseState.OPEN, CloseState.PREPARED, Role.PREPARER),
                        tuple(1, CloseState.PREPARED, CloseState.REVIEWED, Role.REVIEWER),
                        tuple(1, CloseState.REVIEWED, CloseState.STALE, Role.SYSTEM),
                        tuple(2, null, CloseState.OPEN, Role.SYSTEM),
                        tuple(2, CloseState.OPEN, CloseState.PREPARED, Role.PREPARER),
                        tuple(2, CloseState.PREPARED, CloseState.REVIEWED, Role.REVIEWER),
                        tuple(2, CloseState.REVIEWED, CloseState.APPROVED, Role.APPROVER),
                        tuple(2, CloseState.APPROVED, CloseState.LOCKED, Role.SYSTEM),
                        tuple(3, null, CloseState.OPEN, Role.APPROVER),
                        tuple(3, CloseState.OPEN, CloseState.PREPARED, Role.PREPARER),
                        tuple(3, CloseState.PREPARED, CloseState.REVIEWED, Role.REVIEWER),
                        tuple(3, CloseState.REVIEWED, CloseState.APPROVED, Role.APPROVER),
                        tuple(3, CloseState.APPROVED, CloseState.LOCKED, Role.SYSTEM));
    }

    @Test
    void reopenCanBeRejectedAndPreparedAgain() {
        var base = approveCycle(Close.open(key(D), "r1").close(), "base");
        var x = apply(base, Action.REOPEN, "late", Role.APPROVER, "late batch", "r2").close();
        x = apply(x, Action.PREPARE, "p1", Role.PREPARER, "ok", null).close();
        x = apply(x, Action.REVIEW, "r1", Role.REVIEWER, "ok", null).close();
        x = apply(x, Action.REJECT, "a1", Role.APPROVER, "recheck", null).close();
        assertThat(x.latest().state()).isEqualTo(CloseState.OPEN);
        assertThat(x.latest().preparer()).isNull();
        x = approveCycle(x, "retry");
        assertThat(x.latest().state()).isEqualTo(CloseState.LOCKED);
    }

    @Test
    void exceptionReassignmentUsesNextBusinessCloseAfterAbandonedReopen() throws Exception {
        var originKey = key(D);
        var exception =
                new PostCloseException("EX-C", originKey, 1, ExceptionStatus.OPEN, null, null);
        var origin = approveCycle(Close.open(originKey, "r23").close(), "origin");
        var pending = exception.dispose(Disposition.REOPEN, new Actor("ap", Role.APPROVER), 2);

        var reopened =
                apply(origin, Action.REOPEN, "ap", Role.APPROVER, "late batch", "r23-reopen")
                        .close();
        assertThat(reopened.latest().versionNo()).isEqualTo(2);
        assertThat(reopened.latest().state()).isEqualTo(CloseState.OPEN);

        var nextDay = approveCycle(Close.open(key(D2), "r24").close(), "next-day");
        assertThat(nextDay.latest().state()).isEqualTo(CloseState.LOCKED);

        var abandoned =
                apply(reopened, Action.ABANDON_REOPEN, "ap", Role.APPROVER, "cancel reopen", null)
                        .close();
        assertThat(abandoned.latest().state()).isEqualTo(CloseState.ABANDONED);
        assertThat(abandoned.current().orElseThrow().versionNo()).isEqualTo(1);

        var cal =
                BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml")));
        var assignedTo = ExceptionAssignment.assign(originKey, List.of(abandoned, nextDay), cal);
        assertThat(assignedTo).isEqualTo(key(D3));

        var reassigned = pending.onReopenAbandoned(assignedTo);
        assertThat(reassigned.status()).isEqualTo(ExceptionStatus.OPEN);
        assertThat(reassigned.assignedTo()).isEqualTo(key(D3));
        var accepted =
                reassigned.dispose(
                        Disposition.ACCEPT_NEXT_DAY, new Actor("ap", Role.APPROVER), null);
        assertThat(accepted.status()).isEqualTo(ExceptionStatus.RESOLVED);
        assertThat(accepted.assignedTo()).isEqualTo(key(D3));
    }

    @Test
    void acceptNextDayResolvesWithoutNewOriginVersion() {
        var x = approveCycle(Close.open(key(D), "r1").close(), "base");
        int count = x.versions().size();
        var exception =
                new PostCloseException("EX-D", key(D), 1, ExceptionStatus.OPEN, null, null)
                        .dispose(Disposition.ACCEPT_NEXT_DAY, new Actor("ap", Role.APPROVER), null);
        assertThat(exception.status()).isEqualTo(ExceptionStatus.RESOLVED);
        assertThat(x.versions()).hasSize(count);
    }

    @Test
    void approvalProducesOrderedTwoEventSequence() {
        var x = Close.open(key(D), "r1").close();
        x = apply(x, Action.PREPARE, "p", Role.PREPARER, "ok", null).close();
        x = apply(x, Action.REVIEW, "r", Role.REVIEWER, "ok", null).close();
        var out = apply(x, Action.APPROVE, "a", Role.APPROVER, "ok", null);
        assertThat(out.events())
                .extracting(
                        TransitionEvent::versionNo,
                        TransitionEvent::from,
                        TransitionEvent::to,
                        TransitionEvent::role)
                .containsExactly(
                        tuple(1, CloseState.REVIEWED, CloseState.APPROVED, Role.APPROVER),
                        tuple(1, CloseState.APPROVED, CloseState.LOCKED, Role.SYSTEM));
    }
}
