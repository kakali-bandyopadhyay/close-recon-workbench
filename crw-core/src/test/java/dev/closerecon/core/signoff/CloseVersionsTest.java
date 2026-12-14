package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.*;

import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;

class CloseVersionsTest {
    static final BigDecimal T = BigDecimal.valueOf(1000);

    static CloseKey key() {
        return new CloseKey("F", ReconType.R1, LocalDate.of(2026, 12, 23));
    }

    static GuardFacts facts(String run) {
        return GuardFacts.clear(run);
    }

    static Command c(Action a, String u, Role r, String comment, String run) {
        return new Command(a, new Actor(u, r), comment, run);
    }

    static Outcome send(Close x, Action a, String u, Role r, String comment, String newRun) {
        String target = a == Action.REOPEN ? x.current().orElseThrow().runId() : x.latest().runId();
        return x.handle(c(a, u, r, comment, newRun), facts(target), T);
    }

    static Close lock(Close x) {
        x = send(x, Action.PREPARE, "p", Role.PREPARER, "ok", null).close();
        x = send(x, Action.REVIEW, "r", Role.REVIEWER, "ok", null).close();
        return send(x, Action.APPROVE, "a", Role.APPROVER, "ok", null).close();
    }

    @Test
    void newRunStalesAndCreatesNextVersionButLockedCloseIgnoresIt() {
        var x = Close.open(key(), "r1").close();
        x = send(x, Action.PREPARE, "p", Role.PREPARER, "ok", null).close();
        var out = x.onNewRun("r2");
        assertThat(out.close().versions())
                .extracting(CloseVersion::state)
                .containsExactly(CloseState.STALE, CloseState.OPEN);
        assertThat(out.close().latest().runId()).isEqualTo("r2");
        assertThat(out.events()).hasSize(2);
        var locked = lock(Close.open(key(), "r1").close());
        var noop = locked.onNewRun("r2");
        assertThat(noop.close()).isEqualTo(locked);
        assertThat(noop.events()).isEmpty();
    }

    @Test
    void reopenLocksSupersedeWithoutChangingOldLockedVersion() {
        var original = lock(Close.open(key(), "r1").close());
        var prior = original.current().orElseThrow();
        var reopened =
                send(original, Action.REOPEN, "ap", Role.APPROVER, "late batch", "r2").close();
        assertThat(reopened.latest().reopen()).isTrue();
        var locked = lock(reopened);
        assertThat(locked.current().orElseThrow().versionNo()).isEqualTo(2);
        assertThat(locked.supersessions())
                .containsExactly(new Supersession(1, 2, "late batch", "a"));
        assertThat(locked.versions().get(0)).isEqualTo(prior);
        assertThat(locked.isLocked()).isTrue();
    }

    @Test
    void abandonedReopenCanBeRetriedWithoutReusingVersion() {
        var x = lock(Close.open(key(), "r1").close());
        x = send(x, Action.REOPEN, "ap", Role.APPROVER, "batch", "r2").close();
        x = send(x, Action.ABANDON_REOPEN, "ap", Role.APPROVER, "cancel", "r2").close();
        assertThat(x.latest().state()).isEqualTo(CloseState.ABANDONED);
        assertThat(x.current().orElseThrow().versionNo()).isEqualTo(1);
        x = send(x, Action.REOPEN, "ap2", Role.APPROVER, "batch again", "r3").close();
        assertThat(x.latest().versionNo()).isEqualTo(3);
    }

    @Test
    void staleReopenRetainsReopenReason() {
        var x = lock(Close.open(key(), "r1").close());
        x = send(x, Action.REOPEN, "ap", Role.APPROVER, "late batch", "r2").close();
        x = send(x, Action.PREPARE, "p2", Role.PREPARER, "ok", null).close();
        var out = x.onNewRun("r3");
        assertThat(out.close().latest().versionNo()).isEqualTo(3);
        assertThat(out.close().latest().reopen()).isTrue();
        assertThat(out.close().latest().reopenReason()).isEqualTo("late batch");
    }

    @Test
    void reasonRequiredForRejectReopenAndAbandon() {
        var x = Close.open(key(), "r1").close();
        var locked = lock(Close.open(key(), "r1").close());
        assertRefusal(
                () -> send(locked, Action.REOPEN, "a", Role.APPROVER, " ", "r2"),
                Refusal.REASON_REQUIRED);
        var reopen = send(locked, Action.REOPEN, "a", Role.APPROVER, "late", "r2").close();
        assertRefusal(
                () -> send(reopen, Action.ABANDON_REOPEN, "a", Role.APPROVER, "", null),
                Refusal.REASON_REQUIRED);
        var prepared =
                send(
                                Close.open(key(), "r1").close(),
                                Action.PREPARE,
                                "p",
                                Role.PREPARER,
                                "ok",
                                null)
                        .close();
        assertRefusal(
                () -> send(prepared, Action.REJECT, "r", Role.REVIEWER, "", null),
                Refusal.REASON_REQUIRED);
    }

    private static void assertRefusal(Runnable r, Refusal expected) {
        assertThatThrownBy(r::run)
                .isInstanceOfSatisfying(
                        SignOffRefused.class, e -> assertThat(e.refusal()).isEqualTo(expected));
    }
}
