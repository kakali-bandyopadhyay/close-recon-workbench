package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.*;

import dev.closerecon.core.model.*;

import org.junit.jupiter.api.Test;

import java.math.*;
import java.time.*;
import java.util.*;

class GuardsTest {
    static final BigDecimal T = BigDecimal.valueOf(1000);

    static CloseKey key() {
        return new CloseKey("F", ReconType.R1, LocalDate.of(2026, 12, 23));
    }

    static GuardBreak br(String k, boolean commentary) {
        return new GuardBreak(
                k,
                ReasonCode.AMOUNT_DIFF,
                true,
                UsdEffectStatus.COMPUTED,
                new BigDecimal("1001"),
                false,
                commentary);
    }

    static Command cmd(Action a, String u, Role r) {
        return new Command(a, new Actor(u, r), "ok", null);
    }

    static Close prepared() {
        var o = Close.open(key(), "r1");
        return o.close()
                .handle(cmd(Action.PREPARE, "p", Role.PREPARER), GuardFacts.clear("r1"), T)
                .close();
    }

    static Close reviewed() {
        var x = prepared();
        return x.handle(cmd(Action.REVIEW, "r", Role.REVIEWER), GuardFacts.clear("r1"), T).close();
    }

    @Test
    void pendingInputsBlockPrepareReviewAndApproveAndNameSource() {
        var pending =
                new GuardFacts(
                        RunStatus.COMPLETE,
                        "r1",
                        List.of("CUST_A batch 2"),
                        0,
                        List.of(),
                        List.of());
        assertRefusal(
                () ->
                        Close.open(key(), "r1")
                                .close()
                                .handle(cmd(Action.PREPARE, "p", Role.PREPARER), pending, T),
                Refusal.PENDING_INPUT,
                "CUST_A batch 2");
        assertRefusal(
                () -> prepared().handle(cmd(Action.REVIEW, "r", Role.REVIEWER), pending, T),
                Refusal.PENDING_INPUT,
                "CUST_A batch 2");
        assertRefusal(
                () -> reviewed().handle(cmd(Action.APPROVE, "a", Role.APPROVER), pending, T),
                Refusal.PENDING_INPUT,
                "CUST_A batch 2");
    }

    @Test
    void approveRequiresLatestCompleteRunAndPreservesState() {
        var x = reviewed();
        var before = x.latest();
        var facts = new GuardFacts(RunStatus.COMPLETE, "r2", List.of(), 0, List.of(), List.of());
        assertRefusal(
                () -> x.handle(cmd(Action.APPROVE, "a", Role.APPROVER), facts, T),
                Refusal.RUN_NOT_EFFECTIVE,
                "r1");
        assertThat(x.latest()).isEqualTo(before);
    }

    @Test
    void commentaryIsCheckedAtPrepareAndAgainAtApprove() {
        var missing =
                new GuardFacts(
                        RunStatus.COMPLETE,
                        "r1",
                        List.of(),
                        0,
                        List.of(br("break-z", false)),
                        List.of());
        assertRefusal(
                () ->
                        Close.open(key(), "r1")
                                .close()
                                .handle(cmd(Action.PREPARE, "p", Role.PREPARER), missing, T),
                Refusal.COMMENTARY_REQUIRED,
                "break-z");
        var x = reviewed();
        assertRefusal(
                () -> x.handle(cmd(Action.APPROVE, "a", Role.APPROVER), missing, T),
                Refusal.COMMENTARY_REQUIRED,
                "break-z");
    }

    @Test
    void prepareListsEveryFailedGuard() {
        var facts =
                new GuardFacts(
                        RunStatus.BLOCKED_INCOMPLETE,
                        "r1",
                        List.of(),
                        2,
                        List.of(),
                        List.of("EX-1", "EX-2"));
        var ex =
                catchThrowable(
                        () ->
                                Close.open(key(), "r1")
                                        .close()
                                        .handle(cmd(Action.PREPARE, "p", Role.PREPARER), facts, T));
        assertThat(ex).isInstanceOf(SignOffRefused.class);
        var refusal = (SignOffRefused) ex;
        assertThat(refusal.refusal()).isEqualTo(Refusal.GUARD_FAILED);
        assertThat(refusal.details())
                .contains(
                        "BLOCKED_INCOMPLETE",
                        "blockingDqCount=2",
                        "openException=EX-1",
                        "openException=EX-2");
    }

    private static void assertRefusal(Runnable f, Refusal r, String detail) {
        assertThatThrownBy(f::run)
                .isInstanceOfSatisfying(
                        SignOffRefused.class,
                        e -> {
                            assertThat(e.refusal()).isEqualTo(r);
                            assertThat(e.details()).contains(detail);
                        });
    }
}
