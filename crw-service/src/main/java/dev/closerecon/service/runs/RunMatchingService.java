package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.match.Break;
import dev.closerecon.core.match.Match;
import dev.closerecon.core.match.MatchInput;
import dev.closerecon.core.match.MatchRecord;
import dev.closerecon.core.match.MatchResult;
import dev.closerecon.core.match.Matcher;
import dev.closerecon.core.match.PassLabel;
import dev.closerecon.core.match.Side;
import dev.closerecon.core.model.CashBalanceRecord;
import dev.closerecon.core.model.CashMovementRecord;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.ReconType;
import dev.closerecon.core.model.ReasonCode;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.signoff.UsdEffectStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class RunMatchingService {
    private final JdbcClient jdbc;
    private final ActiveSetLoader activeSets;
    private final RunReferenceDataLoader references;
    private final ObjectMapper json;
    private final MeterRegistry meters;
    private final BookRunService bookRuns;
    private final Matcher matcher = new Matcher();

    public RunMatchingService(JdbcClient jdbc, ActiveSetLoader activeSets, RunReferenceDataLoader references,
                              ObjectMapper json, MeterRegistry meters, BookRunService bookRuns) {
        this.jdbc = jdbc;
        this.activeSets = activeSets;
        this.references = references;
        this.json = json;
        this.meters = meters;
        this.bookRuns = bookRuns;
    }

    public MatchResult matchAndPersist(String runId, String fund, String reconType, LocalDate date,
                                       List<String> requiredSources) {
        ReconType type = ReconType.valueOf(reconType);
        List<String> activeSources = new ArrayList<>(requiredSources);
        if (type == ReconType.R2A) {
            activeSources.addAll(List.of("INT_CASH", "INT_TRD", "CUST_A", "CUST_B"));
        }
        activeSources = activeSources.stream().distinct().toList();
        ActiveSet active = activeSets.load(fund, date, activeSources);
        List<MatchRecord> internal = new ArrayList<>();
        List<MatchRecord> external = new ArrayList<>();
        addRecords(type, active, internal, external);
        RunReferenceDataLoader.LoadedReferences runReferences = references.load(runId);
        if (type == ReconType.R4 || type == ReconType.R5)
            return bookRuns.run(runId, fund, reconType, date, activeSources);
        List<Break> r2bBreaks = type == ReconType.R2A
                ? computeR2bBreaks(fund, date, active, runReferences.matchContext()) : List.of();
        MatchInput input = new MatchInput(type, fund, date, internal, external, r2bBreaks);
        MatchResult result = matcher.match(input, runReferences.matchContext());
        Map<String, MatchRecord> records = new HashMap<>();
        internal.forEach(record -> records.put(record.recordId(), record));
        external.forEach(record -> records.put(record.recordId(), record));
        for (Match match : result.matches()) {
            insertMatch(runId, match);
        }
        for (Break breakRow : result.breaks()) {
            UsdEffect.Result effect = UsdEffect.calculate(type, breakRow.reason(), breakRow.internalIds(),
                    breakRow.externalIds(), records, runReferences.fxRate(date, breakRow.ccy()));
            insertBreak(runId, fund, reconType, date, breakRow, effect);
            meters.counter("crw.breaks.created", "reason", breakRow.reason().name()).increment();
        }
        return result;
    }

    private List<Break> computeR2bBreaks(String fund, LocalDate date, ActiveSet active,
                                         dev.closerecon.core.match.MatchContext context) {
        List<MatchRecord> internal = new ArrayList<>();
        List<MatchRecord> external = new ArrayList<>();
        active.cashMovements().forEach(record -> add(MatchRecord.of(record,
                side(record.sourceRecord().source().name())), internal, external));
        return matcher.match(new MatchInput(ReconType.R2B, fund, date, internal, external, List.of()), context)
                .breaks();
    }

    private List<ReasonCode> readReasons(String raw) {
        try {
            List<ReasonCode> values = new ArrayList<>();
            json.readTree(raw).forEach(value -> values.add(ReasonCode.valueOf(value.asText())));
            return values;
        } catch (Exception e) {
            throw new IllegalStateException("Invalid R2B secondary reasons JSON", e);
        }
    }

    private List<String> readStrings(String raw) {
        try {
            List<String> values = new ArrayList<>();
            json.readTree(raw).forEach(value -> values.add(value.asText()));
            return values;
        } catch (Exception e) {
            throw new IllegalStateException("Invalid R2B break ids JSON", e);
        }
    }

    private void addRecords(ReconType type, ActiveSet active, List<MatchRecord> internal,
                            List<MatchRecord> external) {
        switch (type) {
            case R1 -> active.positions().forEach(record -> add(MatchRecord.of(record,
                    side(record.sourceRecord().source().name())), internal, external));
            case R2A -> active.cashBalances().forEach(record -> add(MatchRecord.of(record,
                    side(record.sourceRecord().source().name())), internal, external));
            case R2B -> active.cashMovements().forEach(record -> add(MatchRecord.of(record,
                    side(record.sourceRecord().source().name())), internal, external));
            case R3 -> active.trades().forEach(record -> add(MatchRecord.of(record,
                    side(record.sourceRecord().source().name())), internal, external));
        }
    }

    private Side side(String sourceId) {
        return sourceId.startsWith("INT_") ? Side.INT : Side.EXT;
    }

    private void add(MatchRecord record, List<MatchRecord> internal, List<MatchRecord> external) {
        if (record.side() == Side.INT) internal.add(record);
        else external.add(record);
    }

    private void insertMatch(String runId, Match match) {
        Map<String, Object> differences = new HashMap<>();
        differences.put("score", match.score());
        differences.put("warnings", match.warnings());
        jdbc.sql("INSERT INTO match(id,run_id,match_type,internal_ids,external_ids,differences) "
                        + "VALUES (:id,:run,:type,CAST(:internal AS jsonb),CAST(:external AS jsonb),CAST(:diff AS jsonb))")
                .param("id", UUID.randomUUID())
                .param("run", runId)
                .param("type", match.pass().name())
                .param("internal", writeJson(match.internalIds()))
                .param("external", writeJson(match.externalIds()))
                .param("diff", writeJson(differences))
                .update();
    }

    private void insertBreak(String runId, String fund, String reconType, LocalDate date, Break breakRow,
                             UsdEffect.Result effect) {
        BigDecimal materiality = effect.status() == UsdEffectStatus.COMPUTED
                ? effect.usdEffect().abs() : null;
        Map<String, Object> details = new HashMap<>();
        details.put("kind", reconType + "." + breakRow.reason().name());
        details.put("pass", breakRow.pass().name());
        if (breakRow.explained() != null) details.put("explained", breakRow.explained());
        jdbc.sql("INSERT INTO break(id,run_id,break_key,reason_code,fund_id,account_id,security_or_ref,details,"
                        + "recon_type,as_of_date,secondary_reasons,internal_ids,external_ids,signed_diff,materiality_usd,"
                        + "usd_effect,usd_effect_status,as_of_ccy) VALUES (:id,:run,:key,:reason,:fund,:account,:ref,"
                        + "CAST(:details AS jsonb),:type,:date,CAST(:secondary AS jsonb),CAST(:internal AS jsonb),"
                        + "CAST(:external AS jsonb),:diff,:materiality,:effect,:effectStatus,:ccy)")
                .param("id", UUID.randomUUID())
                .param("run", runId)
                .param("key", breakRow.breakKey())
                .param("reason", breakRow.reason().name())
                .param("fund", fund)
                .param("account", breakRow.accountId())
                .param("ref", breakRow.securityOrRef())
                .param("details", writeJson(details))
                .param("type", reconType)
                .param("date", date)
                .param("secondary", writeJson(breakRow.secondary().stream().map(Enum::name).toList()))
                .param("internal", writeJson(breakRow.internalIds()))
                .param("external", writeJson(breakRow.externalIds()))
                .param("diff", breakRow.signedDiff())
                .param("materiality", materiality)
                .param("effect", effect.usdEffect())
                .param("effectStatus", effect.status().name())
                .param("ccy", breakRow.ccy())
                .update();
    }

    private String writeJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("Could not encode match result", e);
        }
    }
}
