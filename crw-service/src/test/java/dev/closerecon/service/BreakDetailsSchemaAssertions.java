package dev.closerecon.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;

public final class BreakDetailsSchemaAssertions {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Schema SCHEMA = loadSchema();

  private BreakDetailsSchemaAssertions() {}

  public static void assertValid(JsonNode details) {
    Set<?> errors = Set.copyOf(SCHEMA.walk(details, true).getErrors());
    assertThat(errors).isEmpty();
  }

  private static Schema loadSchema() {
    try {
      JsonNode schema = JSON.readTree(Path.of("..", "docs", "break-details.schema.json").toFile());
      return SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12).getSchema(schema);
    } catch (Exception e) {
      throw new IllegalStateException("Could not load break details schema", e);
    }
  }

  public static void assertEveryKindHasAValidExample() {
    JsonNode branches;
    try {
      branches = JSON.readTree(Path.of("..", "docs", "break-details.schema.json").toFile()).path("oneOf");
    } catch (Exception e) {
      throw new IllegalStateException("Could not load break details schema", e);
    }
    assertThat(branches).isNotEmpty();
    for (JsonNode branch : branches) {
      ObjectNode example = JSON.createObjectNode();
      JsonNode properties = branch.path("properties");
      String kind = properties.path("kind").path("const").asText();
      example.put("kind", kind);
      branch.path("required").forEach(required -> {
        String name = required.asText();
        if (name.equals("kind")) return;
        JsonNode property = properties.path(name);
        if (property.path("enum").isArray()) {
          JsonNode candidate = property.path("enum").get(0);
          example.set(name, candidate);
        } else if (property.path("type").isArray()) {
          example.putNull(name);
        } else if (property.path("type").asText().equals("array")) {
          ObjectNode invalidInput = JSON.createObjectNode();
          invalidInput.put("book", "IBOR");
          invalidInput.put("field", "price");
          invalidInput.putNull("value");
          example.putArray(name).add(invalidInput);
        } else if (property.path("type").asText().equals("number")) {
          example.put(name, 1);
        } else {
          example.put(name, "TEST");
        }
      });
      assertValid(example);
    }
    assertThat(SCHEMA.walk(JSON.createObjectNode().put("kind", "R9.UNKNOWN"), true).getErrors())
        .isNotEmpty();
  }

  public static Set<String> declaredKinds() {
    try {
      return JSON.readTree(Path.of("..", "docs", "break-details.schema.json").toFile()).path("oneOf")
          .valueStream().map(branch -> branch.path("properties").path("kind").path("const").asText())
          .collect(Collectors.toUnmodifiableSet());
    } catch (Exception e) {
      throw new IllegalStateException("Could not load break details schema", e);
    }
  }
}
