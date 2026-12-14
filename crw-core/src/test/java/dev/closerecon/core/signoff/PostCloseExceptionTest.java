package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.*;

import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.api.Test;

import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;

class PostCloseExceptionTest {
    CloseKey d(LocalDate date) {
        return new CloseKey("F", ReconType.R1, date);
    }

    BusinessCalendar cal() throws Exception {
        return BusinessCalendar.fromYaml(Files.newInputStream(Path.of("../config/holidays.yml")));
    }

    @Test
    void everyLegalExceptionStatusChangeAndIllegalChange() {
        var origin = d(LocalDate.of(2026, 12, 23));
        var open = new PostCloseException("EX1", origin, 1, ExceptionStatus.OPEN, null, null);
        var accepted =
                open.dispose(Disposition.ACCEPT_NEXT_DAY, new Actor("a", Role.APPROVER), null);
        assertThat(accepted.status()).isEqualTo(ExceptionStatus.RESOLVED);
        assertThat(accepted.blocksPrepare()).isFalse();
        var pending = open.dispose(Disposition.REOPEN, new Actor("a", Role.APPROVER), 3);
        assertThat(pending.status()).isEqualTo(ExceptionStatus.REOPEN_PENDING);
        assertThat(pending.reopenVersion()).isEqualTo(3);
        assertThat(pending.onReopenLocked().status()).isEqualTo(ExceptionStatus.RESOLVED_BY_REOPEN);
        var returned = pending.onReopenAbandoned(d(LocalDate.of(2026, 12, 28)));
        assertThat(returned.status()).isEqualTo(ExceptionStatus.OPEN);
        assertThat(returned.assignedTo()).isEqualTo(d(LocalDate.of(2026, 12, 28)));
        assertThat(returned.blocksPrepare()).isTrue();
        assertThatThrownBy(
                        () ->
                                accepted.dispose(
                                        Disposition.REOPEN, new Actor("a", Role.APPROVER), 2))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> accepted.onReopenLocked())
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void onlyApproverMayDispose() {
        var e =
                new PostCloseException(
                        "EX1", d(LocalDate.of(2026, 12, 23)), 1, ExceptionStatus.OPEN, null, null);
        assertThatThrownBy(
                        () ->
                                e.dispose(
                                        Disposition.ACCEPT_NEXT_DAY,
                                        new Actor("r", Role.REVIEWER),
                                        null))
                .isInstanceOfSatisfying(
                        SignOffRefused.class,
                        x -> assertThat(x.refusal()).isEqualTo(Refusal.ROLE_NOT_PERMITTED));
    }

    @Test
    void assignmentPicksEarliestOpenOrCreatesNextBusinessKey() throws Exception {
        var d23 = d(LocalDate.of(2026, 12, 23));
        var d24 = d(LocalDate.of(2026, 12, 24));
        var d28 = d(LocalDate.of(2026, 12, 28));
        var locked =
                Close.restore(
                        d23,
                        List.of(
                                new CloseVersion(
                                        1, "r1", CloseState.LOCKED, false, null, "p", "r", "a")),
                        List.of());
        var open = Close.open(d24, "r2").close();
        assertThat(ExceptionAssignment.assign(d23, List.of(locked, open), cal())).isEqualTo(d24);
        var locked24 =
                Close.restore(
                        d24,
                        List.of(
                                new CloseVersion(
                                        1, "r2", CloseState.LOCKED, false, null, "p", "r", "a")),
                        List.of());
        assertThat(ExceptionAssignment.assign(d24, List.of(locked, locked24), cal()))
                .isEqualTo(d28);
    }

    @Test
    void lockedCloseWithAbandonedReopenStillCountsAsLocked() throws Exception {
        var d23 = d(LocalDate.of(2026, 12, 23));
        var base =
                Close.restore(
                        d23,
                        List.of(
                                new CloseVersion(
                                        1, "r1", CloseState.LOCKED, false, null, "p", "r", "a"),
                                new CloseVersion(
                                        2,
                                        "r2",
                                        CloseState.ABANDONED,
                                        true,
                                        "late",
                                        "p",
                                        null,
                                        null)),
                        List.of());
        assertThat(base.isLocked()).isTrue();
        var next = Close.open(d(LocalDate.of(2026, 12, 24)), "r3").close();
        assertThat(ExceptionAssignment.assign(d23, List.of(base, next), cal()))
                .isEqualTo(next.key());
    }
}
