package dev.closerecon.service.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.closerecon.core.calendar.BusinessCalendar;
import dev.closerecon.core.hash.CanonicalJson;
import dev.closerecon.core.hash.ContentHash;
import dev.closerecon.core.model.EnvelopeRules;
import dev.closerecon.core.model.MovementType;
import dev.closerecon.core.model.SourceId;
import dev.closerecon.service.ingest.IngestConfiguration.ExpectedSources;
import jakarta.validation.Validator;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import org.springframework.stereotype.Component;

@Component
public class FeedValidator {
  private final ObjectMapper mapper;
  private final Validator validator;
  private final BusinessCalendar calendar;
  private final ExpectedSources expected;

  public FeedValidator(
      ObjectMapper mapper,
      Validator validator,
      BusinessCalendar calendar,
      ExpectedSources expected) {
    this.mapper = mapper;
    this.validator = validator;
    this.calendar = calendar;
    this.expected = expected;
  }

  public ValidatedFeed parse(String topic, String raw) {
    try {
      JsonNode root = CanonicalJson.parse(raw);
      IngestMessages.Feed feed = mapper.treeToValue(root, IngestMessages.Feed.class);
      var violations = validator.validate(feed);
      if (!violations.isEmpty())
        throw invalid(violations.iterator().next().getPropertyPath() + " is required");
      if (feed.schema_version() < 1 || feed.schema_version() > 2) throw invalid("unsupported schema_version");
      SourceId source;
      try {
        source = SourceId.valueOf(feed.source_id());
      } catch (IllegalArgumentException ex) {
        throw invalid("unknown source_id");
      }
      LocalDate date = LocalDate.parse(feed.as_of_date());
      if (!calendar.isBusinessDay(date)) throw invalid("as_of_date must be a business day");
      var fund = expected.fund(feed.fund_id());
      if (fund == null) throw invalid("fund_id is not configured");
      if (!allowedTopic(topic, source, feed.record_type()))
        throw invalid("source_id or record_type is not allowed on topic");
      String action = feed.action();
      if (!EnvelopeRules.validAction(action, feed.corrects()))
        throw invalid("action/corrects envelope fields are inconsistent");
      JsonNode payload = feed.payload();
      if (payload == null || payload.isNull()) {
        if (!"CANCEL".equals(action)) throw invalid("payload is required except for CANCEL");
        payload = CanonicalJson.parse("{}");
      }
      if (!payload.isObject()) throw invalid("payload must be an object");
      if (source != SourceId.INT_TRD && feed.schema_version() != 1)
        throw invalid("schema_version must be 1 for this source");
      if (source == SourceId.INT_TRD && feed.schema_version() == 2
          && !Set.of("TRADE_ALLOCATION", "TRADE_CONFIRM").contains(feed.record_type()))
        throw invalid("schema_version 2 is only valid for trades");
      if (source == SourceId.INT_TRD && feed.schema_version() == 1
          && (payload.has("trade_time") || payload.has("lot_ref")))
        throw invalid("schema version 1 cannot carry trade_time or lot_ref");
      validatePayload(feed.record_type(), payload, "CANCEL".equals(action));
      return new ValidatedFeed(
          feed,
          root,
          payload,
          topic,
          date,
          ContentHash.sha256(CanonicalJson.canonicalize(payload)),
          CanonicalJson.canonicalize(root));
    } catch (InvalidMessageException e) {
      throw e;
    } catch (Exception e) {
      throw new InvalidMessageException("invalid feed message", e);
    }
  }

  public ValidatedManifest parseManifest(String raw) {
    try {
      JsonNode root = CanonicalJson.parse(raw);
      IngestMessages.Manifest m = mapper.treeToValue(root, IngestMessages.Manifest.class);
      var v = validator.validate(m);
      if (!v.isEmpty()) throw invalid(v.iterator().next().getPropertyPath() + " is required");
      SourceId.valueOf(m.source_id());
      if (m.schema_version() != 1 && !(m.schema_version() == 2 && "INT_TRD".equals(m.source_id())))
        throw invalid("unsupported manifest schema_version");
      LocalDate date = LocalDate.parse(m.as_of_date());
      if (!calendar.isBusinessDay(date)) throw invalid("as_of_date must be a business day");
      if (expected.fund(m.fund_id()) == null) throw invalid("fund_id is not configured");
      if (m.batch_seq() < 1 || m.record_count() < 0)
        throw invalid("batch_seq must be >=1 and record_count >=0");
      if (!Set.of("BASE", "CORRECTION").contains(m.batch_kind()))
        throw invalid("invalid batch_kind");
      if ((m.batch_seq() == 1) != "BASE".equals(m.batch_kind()))
        throw invalid("batch_seq 1 must be BASE and later batches CORRECTION");
      if (!m.content_hash().matches("[0-9a-f]{64}"))
        throw invalid("content_hash must be 64 lowercase hex characters");
      return new ValidatedManifest(m, root, date, CanonicalJson.canonicalize(root));
    } catch (InvalidMessageException e) {
      throw e;
    } catch (Exception e) {
      throw new InvalidMessageException("invalid manifest", e);
    }
  }

  private static boolean allowedTopic(String t, SourceId s, String r) {
    return switch (t) {
      case "recon.internal.positions.v1" -> s == SourceId.INT_POS && r.equals("POSITION");
      case "recon.internal.trades.v1" -> s == SourceId.INT_TRD && r.equals("TRADE_ALLOCATION");
      case "recon.internal.cash.v1" ->
          s == SourceId.INT_CASH && Set.of("CASH_BALANCE", "CASH_MOVEMENT").contains(r);
      case "recon.internal.ibor.v1" -> s == SourceId.INT_IBOR && Set.of("IBOR_LOT", "IBOR_VALUATION").contains(r);
      case "recon.abor.v1" -> s == SourceId.ABOR && Set.of("ABOR_POSITION", "ABOR_LOT").contains(r);
      case "recon.custodian.statements.v1" ->
          Set.of(SourceId.CUST_A, SourceId.CUST_B).contains(s)
              && Set.of("HOLDING", "CASH_BALANCE", "CASH_MOVEMENT").contains(r);
      case "recon.pb.statements.v1" ->
          Set.of(SourceId.PB_A, SourceId.PB_B).contains(s)
              && Set.of("HOLDING", "CASH_BALANCE", "CASH_MOVEMENT", "TRADE_CONFIRM").contains(r);
      default -> false;
    };
  }

  private static void validatePayload(String type, JsonNode p, boolean cancel) {
    if (cancel) return;
    List<String> required =
        switch (type) {
          case "POSITION", "HOLDING" ->
              List.of("account_id", "security_id", "currency", "quantity", "price");
          case "TRADE_ALLOCATION", "TRADE_CONFIRM" ->
              List.of(
                  "account_id",
                  "security_id",
                  "currency",
                  "trade_id",
                  "block_id",
                  "side",
                  "trade_date",
                  "settlement_date",
                  "quantity",
                  "price",
                  "settlement_cash");
          case "CASH_BALANCE" ->
              List.of("account_id", "currency", "opening_balance", "closing_balance");
          case "CASH_MOVEMENT" ->
              List.of(
                  "account_id",
                  "currency",
                  "movement_id",
                  "value_date",
                  "signed_amount",
                  "movement_type",
                  "reference");
          case "IBOR_LOT", "ABOR_LOT" -> List.of("account_id", "security_id", "currency", "lot_id",
              "open_trade_date", "open_seq", "open_qty", "unit_cost", "remaining_qty", "relieved_qty_today", "status");
          case "IBOR_VALUATION" -> List.of("account_id", "security_id", "currency");
          case "ABOR_POSITION" -> List.of("account_id", "security_id", "currency", "quantity", "book_cost");
          default -> throw invalid("unknown record_type");
        };
    for (String f : required)
      if (p.get(f) == null
          || p.get(f).isNull()
          || p.get(f).isTextual() && p.get(f).asText().isBlank())
        throw invalid("payload." + f + " is required");
    if (required.contains("currency")
        && (!p.get("currency").isTextual() || !p.get("currency").asText().matches("[A-Z]{3}")))
      throw invalid("payload.currency must be ISO-like three-letter code");
    if ((type.equals("TRADE_ALLOCATION") || type.equals("TRADE_CONFIRM"))
        && !Set.of("BUY", "SELL").contains(p.get("side").asText()))
      throw invalid("payload.side must be BUY or SELL");
    if (type.equals("CASH_MOVEMENT"))
      try {
        MovementType.valueOf(p.get("movement_type").asText());
      } catch (Exception e) {
        throw invalid("invalid movement_type");
      }
    for (String f :
        List.of(
            "quantity", "price", "opening_balance", "closing_balance", "settlement_cash", "signed_amount",
            "book_cost", "open_qty", "unit_cost", "remaining_qty", "relieved_qty_today", "fx_to_usd", "accrued_interest"))
      if (p.hasNonNull(f) && !p.get(f).isNumber()) throw invalid("payload." + f + " must be numeric");
    for (String f : List.of("account_id", "security_id", "currency", "trade_id", "block_id", "side", "lot_id",
        "status", "price_source", "day_count", "movement_id", "movement_type", "reference", "lot_ref",
        "trade_time", "open_trade_date", "open_trade_time", "price_time", "trade_date", "settlement_date", "value_date"))
      if (p.has(f) && !p.get(f).isNull() && !p.get(f).isTextual())
        throw invalid("payload." + f + " must be text");
    for (String f : List.of("trade_date", "settlement_date", "value_date"))
      if (p.has(f))
        try {
          LocalDate.parse(p.get(f).asText());
        } catch (Exception e) {
          throw invalid("payload." + f + " must be ISO date");
        }
    for (String f : List.of("open_seq"))
      if (p.has(f) && (!p.get(f).isIntegralNumber() || !p.get(f).canConvertToLong()))
        throw invalid("payload." + f + " must be an integer");
    for (String f : List.of("open_trade_date"))
      if (p.hasNonNull(f))
        try { LocalDate.parse(p.get(f).asText()); }
        catch (Exception e) { throw invalid("payload." + f + " must be ISO date"); }
    for (String f : List.of("open_trade_time", "price_time"))
      if (p.hasNonNull(f))
        try { java.time.Instant.parse(p.get(f).asText()); }
        catch (Exception e) { throw invalid("payload." + f + " must be ISO instant"); }
    if (Set.of("IBOR_LOT", "ABOR_LOT").contains(type) && p.hasNonNull("status")
        && !Set.of("OPEN", "CLOSED_TODAY").contains(p.get("status").asText()))
      throw invalid("payload.status is unknown");
    if (p.hasNonNull("day_count") && !Set.of("30/360", "ACT/360", "ACT/365F").contains(p.get("day_count").asText()))
      throw invalid("payload.day_count is unsupported");
    for (String f : List.of("open_qty", "unit_cost", "remaining_qty", "relieved_qty_today", "book_cost",
        "fx_to_usd", "accrued_interest"))
      if (p.has(f) && !p.get(f).isNull() && !p.get(f).isNumber()) throw invalid("payload." + f + " must be numeric");
  }

  private static InvalidMessageException invalid(String m) {
    return new InvalidMessageException(m);
  }

  public record ValidatedFeed(
      IngestMessages.Feed message,
      JsonNode root,
      JsonNode payload,
      String topic,
      LocalDate asOf,
      String payloadSha,
      String canonicalMessage) {}

  public record ValidatedManifest(
      IngestMessages.Manifest message, JsonNode root, LocalDate asOf, String canonicalMessage) {}
}
