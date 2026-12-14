package dev.closerecon.core.signoff;

import static org.assertj.core.api.Assertions.*;

import dev.closerecon.core.model.ReconType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Stream;

class TransitionTableTest {
    record Row(String[] c) {
        @Override
        public String toString() {
            return c[0];
        }
    }

    static Stream<Row> rows() throws Exception {
        return Files.readAllLines(Path.of("../fixtures/k2_transitions.csv")).stream()
                .skip(1)
                .map(s -> new Row(s.split(",", -1)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rows")
    void matchesTransitionOracle(Row row) {
        String[] c = row.c();
        CloseState from = CloseState.valueOf(c[1]);
        boolean reopen = c[2].equals("Y");
        Action action = Action.valueOf(c[3]);
        Role role = Role.valueOf(c[4]);
        String same = c[5];
        CloseKey key = new CloseKey("F", ReconType.R1, LocalDate.of(2026, 12, 23));
        var versions = new ArrayList<CloseVersion>();
        if (reopen)
            versions.add(
                    new CloseVersion(
                            1, "r0", CloseState.LOCKED, false, null, "u-prep", "u-rev", "u-appr"));
        int n = reopen ? 2 : 1;
        versions.add(
                new CloseVersion(
                        n,
                        "r1",
                        from,
                        reopen,
                        reopen ? "late batch" : null,
                        from == CloseState.PREPARED
                                        || from == CloseState.REVIEWED
                                        || from == CloseState.APPROVED
                                        || from == CloseState.LOCKED
                                ? "u-prep"
                                : null,
                        from == CloseState.REVIEWED
                                        || from == CloseState.APPROVED
                                        || from == CloseState.LOCKED
                                ? "u-rev"
                                : null,
                        from == CloseState.APPROVED || from == CloseState.LOCKED
                                ? "u-appr"
                                : null));
        Close close = Close.restore(key, versions, List.of());
        String user =
                switch (same) {
                    case "PREPARER" -> "u-prep";
                    case "REVIEWER" -> "u-rev";
                    default -> "u-" + role.name().toLowerCase(Locale.ROOT);
                };
        String comment = "test";
        var facts = GuardFacts.clear(action == Action.REOPEN ? "r0" : "r1");
        var cmd = new Command(action, new Actor(user, role), comment, "r2");
        if (c[6].equals("ALLOWED")) {
            var out = close.handle(cmd, facts, new BigDecimal("1000"));
            CloseVersion acted =
                    out.close().versions().stream()
                            .filter(v -> v.versionNo() == n)
                            .findFirst()
                            .orElseThrow();
            assertThat(acted.state()).isEqualTo(c[8].isBlank() ? from : CloseState.valueOf(c[8]));
            if (c[9].equals("Y")) {
                assertThat(out.close().versions()).hasSize(n + 1);
                assertThat(out.close().latest().state()).isEqualTo(CloseState.OPEN);
                assertThat(out.close().latest().reopen()).isTrue();
            } else assertThat(out.close().versions()).hasSize(n);
        } else {
            var ex = catchThrowable(() -> close.handle(cmd, facts, new BigDecimal("1000")));
            assertThat(ex).isInstanceOf(SignOffRefused.class);
            var refused = (SignOffRefused) ex;
            assertThat(refused.refusal().name()).isEqualTo(c[6]);
            assertThat(refused.refusal().httpStatus()).isEqualTo(Integer.parseInt(c[7]));
        }
    }
}
