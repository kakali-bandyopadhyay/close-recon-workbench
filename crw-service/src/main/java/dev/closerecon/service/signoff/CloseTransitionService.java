package dev.closerecon.service.signoff;

import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.RunStatus;
import dev.closerecon.core.signoff.Action;
import dev.closerecon.core.signoff.Actor;
import dev.closerecon.core.signoff.Close;
import dev.closerecon.core.signoff.CloseState;
import dev.closerecon.core.signoff.Command;
import dev.closerecon.core.signoff.GuardBreak;
import dev.closerecon.core.signoff.GuardFacts;
import dev.closerecon.core.signoff.Outcome;
import dev.closerecon.core.signoff.Refusal;
import dev.closerecon.core.signoff.SignOffRefused;
import dev.closerecon.core.signoff.UsdEffectStatus;
import dev.closerecon.service.ingest.IngestStatusQuery;
import dev.closerecon.service.FundLock;
import dev.closerecon.service.runs.BreakEpisodeService;
import dev.closerecon.service.runs.CloseLifecycleService;
import dev.closerecon.service.runs.LifecyclePersistence;
import dev.closerecon.service.runs.RunService;
import dev.closerecon.service.runs.EffectiveBreakTiming;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CloseTransitionService {
    private final JdbcClient jdbc;
    private final CloseLifecycleService closes;
    private final IngestStatusQuery ingest;
    private final LifecyclePersistence persistence;
    private final BreakEpisodeService episodes;
    private final RunService runs;
    private final BigDecimal threshold;
    private final PostCloseExceptionService postCloseExceptions;
    private final FundLock fundLock;
    private final EffectiveBreakTiming breakTiming;

    public CloseTransitionService(JdbcClient jdbc, CloseLifecycleService closes, IngestStatusQuery ingest,
                                  LifecyclePersistence persistence, BreakEpisodeService episodes,
                                  RunService runs,
                                  @Value("${crw.materiality.threshold-usd:10000}") BigDecimal threshold,
                                  @Lazy PostCloseExceptionService postCloseExceptions,
                                  FundLock fundLock, EffectiveBreakTiming breakTiming) {
        this.jdbc = jdbc;
        this.closes = closes;
        this.ingest = ingest;
        this.persistence = persistence;
        this.episodes = episodes;
        this.runs = runs;
        this.threshold = threshold;
        this.postCloseExceptions = postCloseExceptions;
        this.fundLock = fundLock;
        this.breakTiming = breakTiming;
    }

    @Transactional
    public TransitionResult transition(UUID closeId, int versionNo, Action action, String comment,
                                       String ifMatch, Actor actor) {
        fundLock.acquire(fundId(closeId));
        CloseScope scope = scope(closeId);
        Close close = closes.load(closeId, true);
        var latest = close.latest();
        if (versionNo != latest.versionNo() || latest.state().terminal()) {
            throw new SignOffRefused(Refusal.ILLEGAL_TRANSITION,
                    List.of("version=" + versionNo, "latestState=" + latest.state().name()));
        }
        if (ifMatch == null || ifMatch.isBlank()) throw new MissingIfMatchException();
        long expected = parseEtag(ifMatch);
        long actual = jdbc.sql("SELECT version FROM close_version WHERE close_id=:close AND version_no=:number")
                .param("close", closeId)
                .param("number", versionNo)
                .query(Long.class)
                .single();
        if (expected != actual) throw new EtagMismatchException();
        GuardFacts facts = guardFacts(scope, latest.runId());
        if ((action == Action.APPROVE || action == Action.LOCK) && facts.pendingInputs().isEmpty()
                && hasUnconsumedCompleteTrigger(scope)) {
            throw new SignOffRefused(Refusal.RUN_NOT_EFFECTIVE,
                    List.of(latest.runId(), "unconsumed COMPLETE trigger"));
        }
        Outcome outcome = close.handle(new Command(action, actor, comment, null), facts, threshold);
        if (action == Action.APPROVE && !facts.openExceptionIds().isEmpty()) {
            throw new SignOffRefused(Refusal.GUARD_FAILED,
                    facts.openExceptionIds().stream().map(id -> "openException=" + id).toList());
        }
        persistence.persistOutcome(closeId, outcome,
                LifecyclePersistence.eventKey(scope.fund, scope.reconType, scope.date));
        if (outcome.close().latest().state() == CloseState.LOCKED) {
            episodes.recompute(scope.fund, scope.reconType);
            if (outcome.close().latest().reopen()) {
                postCloseExceptions.onReopenLocked(closeId, outcome.close().latest().versionNo());
            }
        }
        if (outcome.close().latest().state() == CloseState.ABANDONED
                && outcome.close().latest().reopen()) {
            postCloseExceptions.onReopenAbandoned(closeId, outcome.close().latest().versionNo());
        }
        return new TransitionResult(outcome.close().latest().versionNo(), outcome.close().latest().state().name(),
                etagVersion(closeId, outcome.close().latest().versionNo()));
    }

    @Transactional
    public TransitionResult reopen(UUID closeId, String reason, String ifMatch, Actor actor) {
        fundLock.acquire(fundId(closeId));
        CloseScope scope = scope(closeId);
        return reopenUnderLock(closeId, reason, ifMatch, actor, scope);
    }

    public TransitionResult reopenUnderExistingLocks(UUID closeId, String reason, String ifMatch, Actor actor) {
        CloseScope scope = scope(closeId);
        return reopenUnderLock(closeId, reason, ifMatch, actor, scope);
    }

    private TransitionResult reopenUnderLock(UUID closeId, String reason, String ifMatch, Actor actor,
                                              CloseScope scope) {
        Close close = closes.load(closeId, true);
        var locked = close.current().orElseThrow(() -> new SignOffRefused(Refusal.ILLEGAL_TRANSITION,
                List.of("close is not locked")));
        if (ifMatch == null || ifMatch.isBlank()) throw new MissingIfMatchException();
        long expected = parseEtag(ifMatch);
        long actual = jdbc.sql("SELECT version FROM close_version WHERE close_id=:close AND version_no=:number")
                .param("close", closeId)
                .param("number", locked.versionNo())
                .query(Long.class)
                .single();
        if (expected != actual) throw new EtagMismatchException();
        RunService.RunResult run = runs.createReopenRun(scope.fund, scope.reconType, scope.date);
        GuardFacts facts = guardFacts(scope, locked.runId());
        Outcome outcome = close.handle(new Command(Action.REOPEN, actor, reason, run.id()), facts, threshold);
        persistence.persistOutcome(closeId, outcome,
                LifecyclePersistence.eventKey(scope.fund, scope.reconType, scope.date));
        postCloseExceptions.markReopenPending(closeId, outcome.close().latest().versionNo(), actor, reason);
        return new TransitionResult(outcome.close().latest().versionNo(), outcome.close().latest().state().name(),
                etagVersion(closeId, outcome.close().latest().versionNo()));
    }

    private GuardFacts guardFacts(CloseScope scope, String runId) {
        String status = jdbc.sql("SELECT status FROM recon_run WHERE id=:run")
                .param("run", runId).query(String.class).single();
        String latestComplete = jdbc.sql("SELECT id FROM recon_run WHERE fund_id=:fund AND recon_type=:type "
                        + "AND as_of_date=:date AND status='COMPLETE' ORDER BY run_seq DESC LIMIT 1")
                .param("fund", scope.fund)
                .param("type", scope.reconType)
                .param("date", scope.date)
                .query(String.class)
                .optional().orElse(null);
        int blocking = jdbc.sql("SELECT count(*) FROM dq_result WHERE run_id=:run AND severity='BLOCKING'")
                .param("run", runId).query(Integer.class).single();
        List<GuardBreakRow> rows = jdbc.sql("SELECT b.break_key,b.reason_code,b.details->>'explained',b.usd_effect_status,"
                        + "b.usd_effect,EXISTS(SELECT 1 FROM commentary c WHERE c.break_key=b.break_key AND c.as_of_date=:date) "
                        + "FROM break b WHERE b.run_id=:run ORDER BY b.break_key")
                .param("date", scope.date)
                .param("run", runId)
                .query((rs, row) -> new GuardBreakRow(rs.getString(1), ReasonCode.valueOf(rs.getString(2)),
                        rs.getString(3) == null ? null : Boolean.valueOf(rs.getString(3)),
                        rs.getString(4) == null ? null : UsdEffectStatus.valueOf(rs.getString(4)),
                        rs.getBigDecimal(5), rs.getBoolean(6)))
                .list();
        List<String> timingKeys = "R4".equals(scope.reconType)
                ? rows.stream().map(GuardBreakRow::key).distinct().toList() : List.of();
        var overdue = breakTiming.overdueTiming(scope.fund, scope.reconType, scope.date, timingKeys);
        List<GuardBreak> breaks = rows.stream().map(row -> new GuardBreak(row.key(), row.reason(),
                row.explained(), row.status(), row.effect(), overdue.getOrDefault(row.key(), false), row.commented())).toList();
        List<String> exceptions = jdbc.sql("SELECT id::text FROM post_close_exception WHERE close_id=:close "
                        + "AND status IN ('OPEN','REOPEN_PENDING') ORDER BY id")
                .param("close", scope.id)
                .query(String.class)
                .list();
        return new GuardFacts(RunStatus.valueOf(status), latestComplete,
                ingest.pendingInputReasons(scope.fund, scope.reconType, scope.date), blocking, breaks, exceptions);
    }

    private record GuardBreakRow(String key, ReasonCode reason, Boolean explained, UsdEffectStatus status,
                                 BigDecimal effect, boolean commented) { }

    private long etagVersion(UUID closeId, int versionNo) {
        return jdbc.sql("SELECT version FROM close_version WHERE close_id=:close AND version_no=:number")
                .param("close", closeId).param("number", versionNo).query(Long.class).single();
    }

    private CloseScope scope(UUID closeId) {
        return jdbc.sql("SELECT id,fund_id,recon_type,as_of_date FROM close WHERE id=:id")
                .param("id", closeId)
                .query((rs, row) -> new CloseScope(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3),
                        rs.getDate(4).toLocalDate()))
                .optional().orElseThrow(() -> new java.util.NoSuchElementException("Close not found"));
    }

    private String fundId(UUID closeId) {
        return jdbc.sql("SELECT fund_id FROM close WHERE id=:id")
                .param("id", closeId)
                .query(String.class)
                .optional()
                .orElseThrow(() -> new java.util.NoSuchElementException("Close not found"));
    }

    private boolean hasUnconsumedCompleteTrigger(CloseScope scope) {
        return jdbc.sql("SELECT EXISTS(SELECT 1 FROM run_trigger WHERE fund_id=:fund AND recon_type=:type "
                        + "AND as_of_date=:date AND kind='COMPLETE' AND consumed_at IS NULL)")
                .param("fund", scope.fund).param("type", scope.reconType).param("date", scope.date)
                .query(Boolean.class).single();
    }

    private long parseEtag(String ifMatch) {
        String value = ifMatch.trim();
        if (value.startsWith("W/")) throw new EtagMismatchException();
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            value = value.substring(1, value.length() - 1);
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new EtagMismatchException();
        }
    }

    private record CloseScope(UUID id, String fund, String reconType, LocalDate date) {
    }

    public record TransitionResult(int versionNo, String status, long etagVersion) {
    }

    public static final class MissingIfMatchException extends RuntimeException {
    }

    public static final class EtagMismatchException extends RuntimeException {
    }
}
