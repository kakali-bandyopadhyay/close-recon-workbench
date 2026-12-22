package dev.closerecon.service.runs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.dq.DqRecord;
import dev.closerecon.core.model.CashBalanceRecord;
import dev.closerecon.core.model.CashMovementRecord;
import dev.closerecon.core.model.CorrectionAction;
import dev.closerecon.core.model.FeedRecord;
import dev.closerecon.core.model.MessageIdentity;
import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.PositionRecord;
import dev.closerecon.core.model.SourceId;
import dev.closerecon.core.model.TradeRecord;
import dev.closerecon.core.model.LotRecord;
import dev.closerecon.core.model.LotStatus;
import dev.closerecon.core.model.IborValuationRecord;
import dev.closerecon.core.model.AborPositionRecord;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
public class ActiveSetLoader {
    private final JdbcClient jdbc;
    private final ObjectMapper json;

    public ActiveSetLoader(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    public ActiveSet load(String fund, LocalDate date, List<String> sources) {
        Map<String, String> payloads = new HashMap<>();
        jdbc.sql("SELECT source_id,message_id::text,raw_payload::text FROM ("
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_position UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_trade UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_cash_balance UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_cash_movement UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_ibor_lot UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_abor_lot UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_ibor_valuation UNION ALL "
                        + "SELECT source_id,message_id,raw_payload,fund_id,as_of_date FROM staging_abor_position) s "
                        + "WHERE fund_id=:fund AND as_of_date=:date AND source_id IN (:sources)")
                .param("fund", fund).param("date", date).param("sources", sources)
                .query((rs, n) -> {
                    payloads.put(rs.getString(1) + "|" + rs.getString(2), rs.getString(3));
                    return 1;
                }).list();

        List<Message> messages = jdbc.sql("SELECT source_id,message_id::text,record_type,fund_id,as_of_date,batch_id::text,action,corrects::text,payload_sha256,late "
                        + "FROM ingest_message WHERE fund_id=:fund AND as_of_date=:date AND source_id IN (:sources) ORDER BY source_id,message_id")
                .param("fund", fund).param("date", date).param("sources", sources)
                .query((rs, n) -> new Message(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getDate(5).toLocalDate(), rs.getString(6), rs.getString(7), rs.getString(8), rs.getString(9), rs.getBoolean(10))).list();

        List<Map<String, Object>> issues = jdbc.sql("SELECT code,source_id,message_ids::text FROM ingest_issue WHERE fund_id=:fund AND as_of_date=:date AND status='OPEN' "
                        + "AND code IN ('CORRECTION_CONFLICT','ORPHAN_CORRECTION') AND source_id IN (:sources) ORDER BY code,source_id")
                .param("fund", fund).param("date", date).param("sources", sources)
                .query((rs, n) -> {
                    Map<String, Object> issue = new HashMap<>();
                    issue.put("code", rs.getString(1));
                    issue.put("source", rs.getString(2));
                    issue.put("messageIds", readIds(rs.getString(3)));
                    return issue;
                }).list();

        Set<String> excluded = new HashSet<>();
        for (Map<String, Object> issue : issues) {
            @SuppressWarnings("unchecked")
            List<String> ids = (List<String>) issue.get("messageIds");
            excluded.addAll(ids);
        }
        Set<String> superseded = new HashSet<>();
        for (Message message : messages) {
            if (!excluded.contains(message.messageId) && message.corrects != null
                    && ("REPLACE".equals(message.action) || "CANCEL".equals(message.action))) superseded.add(message.corrects);
        }

        List<PositionRecord> positions = new ArrayList<>();
        List<TradeRecord> trades = new ArrayList<>();
        List<CashBalanceRecord> balances = new ArrayList<>();
        List<CashMovementRecord> movements = new ArrayList<>();
        List<LotRecord> iborLots = new ArrayList<>();
        List<LotRecord> aborLots = new ArrayList<>();
        List<IborValuationRecord> iborValuations = new ArrayList<>();
        List<AborPositionRecord> aborPositions = new ArrayList<>();
        List<DqRecord> dq = new ArrayList<>();
        for (Message message : messages) {
            if (excluded.contains(message.messageId) || superseded.contains(message.messageId) || "CANCEL".equals(message.action)) continue;
            String raw = payloads.get(message.source + "|" + message.messageId);
            if (raw == null) continue;
            JsonNode payload = read(raw);
            FeedRecord feed = feed(message, payload, raw);
            dq.add(dq(message, payload, raw));
            switch (message.recordType) {
                case "POSITION", "HOLDING" -> positions.add(new PositionRecord(feed, decimal(payload, "quantity"), decimal(payload, "price")));
                case "TRADE_ALLOCATION", "TRADE_CONFIRM" -> trades.add(new TradeRecord(feed, text(payload, "trade_id"), text(payload, "block_id"),
                        text(payload, "side"), date(payload, "trade_date"), date(payload, "settlement_date"),
                        decimal(payload, "quantity"), decimal(payload, "price"), decimal(payload, "settlement_cash"),
                        instant(payload, "trade_time"), text(payload, "lot_ref")));
                case "CASH_BALANCE" -> balances.add(new CashBalanceRecord(feed, decimal(payload, "opening_balance"), decimal(payload, "closing_balance")));
                case "CASH_MOVEMENT" -> movements.add(new CashMovementRecord(feed, text(payload, "movement_id"), date(payload, "value_date"),
                        decimal(payload, "signed_amount"), enumValue(MovementType.class, text(payload, "movement_type")), text(payload, "reference")));
                case "IBOR_LOT" -> iborLots.add(lot(feed, payload));
                case "ABOR_LOT" -> aborLots.add(lot(feed, payload));
                case "IBOR_VALUATION" -> iborValuations.add(new IborValuationRecord(feed, decimal(payload, "price"),
                        text(payload, "price_source"), instant(payload, "price_time"), decimal(payload, "fx_to_usd"),
                        decimal(payload, "accrued_interest"), text(payload, "day_count")));
                case "ABOR_POSITION" -> aborPositions.add(new AborPositionRecord(feed, decimal(payload, "quantity"),
                        decimal(payload, "book_cost"), decimal(payload, "price"), text(payload, "price_source"),
                        instant(payload, "price_time"), decimal(payload, "fx_to_usd"), decimal(payload, "accrued_interest"),
                        text(payload, "day_count")));
                default -> { }
            }
        }
        return new ActiveSet(positions, trades, balances, movements, iborLots, aborLots, iborValuations, aborPositions, dq,
                new TreeSet<>(excluded).stream().map(UUID::fromString).toList(), issues);
    }

    private List<String> readIds(String raw) {
        try {
            List<String> result = new ArrayList<>();
            JsonNode ids = json.readTree(raw);
            if (ids.isArray()) ids.forEach(id -> result.add(id.asText()));
            return result;
        } catch (Exception e) {
            throw new IllegalStateException("Invalid ingest issue message_ids JSON", e);
        }
    }

    private JsonNode read(String raw) {
        try { return json.readTree(raw); }
        catch (Exception e) { throw new IllegalStateException("Invalid stored payload JSON", e); }
    }

    private FeedRecord feed(Message m, JsonNode payload, String raw) {
        CorrectionAction action = enumValue(CorrectionAction.class, m.action);
        UUID messageId = UUID.fromString(m.messageId);
        String securityId = m.source.startsWith("INT_") ? text(payload, "security_id")
                : payload.hasNonNull("external_security_id") ? text(payload, "external_security_id")
                : text(payload, "security_id");
        return new FeedRecord(new MessageIdentity(messageId, m.corrects == null ? null : UUID.fromString(m.corrects), action, m.payloadHash),
                SourceId.valueOf(m.source), m.fund, m.date, m.recordType, text(payload, "account_id"), securityId,
                text(payload, "currency"), raw, UUID.fromString(m.batchId));
    }

    private DqRecord dq(Message m, JsonNode p, String raw) {
        return new DqRecord(m.messageId, SourceId.valueOf(m.source), m.fund, m.date, m.recordType,
                text(p, "account_id"), text(p, "security_id"), text(p, "currency"),
                decimal(p, "quantity"), decimal(p, "price"), decimal(p, "opening_balance"), decimal(p, "closing_balance"),
                text(p, "movement_id"), date(p, "value_date"), decimal(p, "signed_amount"),
                enumValue(MovementType.class, text(p, "movement_type")), text(p, "reference"), text(p, "trade_id"),
                text(p, "block_id"), text(p, "side"), date(p, "trade_date"), date(p, "settlement_date"),
                decimal(p, "settlement_cash"), raw);
    }

    private static String text(JsonNode p, String field) { return p.hasNonNull(field) ? p.get(field).asText() : null; }
    private static BigDecimal decimal(JsonNode p, String field) { return p.hasNonNull(field) ? p.get(field).decimalValue() : null; }
    private static LocalDate date(JsonNode p, String field) { return p.hasNonNull(field) ? LocalDate.parse(p.get(field).asText()) : null; }
    private static java.time.Instant instant(JsonNode p, String field) { return p.hasNonNull(field) ? java.time.Instant.parse(p.get(field).asText()) : null; }
    private static LotRecord lot(FeedRecord feed, JsonNode p) {
        return new LotRecord(feed, text(p, "lot_id"), date(p, "open_trade_date"), instant(p, "open_trade_time"),
                p.path("open_seq").asLong(), decimal(p, "open_qty"), decimal(p, "unit_cost"),
                decimal(p, "remaining_qty"), decimal(p, "relieved_qty_today"), enumValue(LotStatus.class, text(p, "status")));
    }
    private static <E extends Enum<E>> E enumValue(Class<E> type, String value) { return value == null ? null : Enum.valueOf(type, value); }
    private record Message(String source, String messageId, String recordType, String fund, LocalDate date, String batchId,
                           String action, String corrects, String payloadHash, boolean late) { }
}
