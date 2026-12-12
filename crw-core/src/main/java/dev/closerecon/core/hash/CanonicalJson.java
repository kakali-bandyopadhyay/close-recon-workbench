package dev.closerecon.core.hash;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;

/** Canonical JSON used for deterministic message and batch hashes. */
public final class CanonicalJson {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true))
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS);
    private CanonicalJson() { }

    public static JsonNode parse(String json) {
        try { return MAPPER.readTree(json); }
        catch (JsonProcessingException e) { throw new IllegalArgumentException("invalid JSON", e); }
    }

    public static String canonicalize(String json) { return canonicalize(parse(json)); }

    public static String canonicalize(JsonNode node) {
        try { return write(node); }
        catch (JsonProcessingException e) { throw new IllegalArgumentException("cannot canonicalize JSON", e); }
    }

    private static String write(JsonNode node) throws JsonProcessingException {
        if (node == null || node.isNull()) return "null";
        if (node.isObject()) {
            TreeMap<String, JsonNode> keys = new TreeMap<>(Comparator.naturalOrder());
            node.fields().forEachRemaining(e -> keys.put(e.getKey(), e.getValue()));
            StringBuilder out = new StringBuilder("{"); boolean first = true;
            for (Map.Entry<String, JsonNode> e : keys.entrySet()) {
                if (!first) out.append(','); first = false;
                out.append(MAPPER.writeValueAsString(e.getKey())).append(':').append(write(e.getValue()));
            }
            return out.append('}').toString();
        }
        if (node.isArray()) {
            StringBuilder out = new StringBuilder("["); boolean first = true;
            for (JsonNode item : node) { if (!first) out.append(','); first = false; out.append(write(item)); }
            return out.append(']').toString();
        }
        if (node.isNumber()) {
            BigDecimal value = node.decimalValue().stripTrailingZeros();
            return value.signum() == 0 ? "0" : value.toPlainString();
        }
        if (node.isBoolean()) return node.booleanValue() ? "true" : "false";
        if (node.isTextual()) return MAPPER.writeValueAsString(node.textValue());
        return MAPPER.writeValueAsString(node.asText());
    }
}
