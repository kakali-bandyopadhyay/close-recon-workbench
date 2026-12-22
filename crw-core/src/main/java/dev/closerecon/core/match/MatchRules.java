package dev.closerecon.core.match;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import dev.closerecon.core.model.ReconType;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.util.EnumMap;
import java.util.Map;

public final class MatchRules {
    private final Map<ReconType, ToleranceRules> rules;

    private final BookTolerances books;

    private MatchRules(Map<ReconType, ToleranceRules> rules, BookTolerances books) {
        this.rules = Map.copyOf(rules);
        this.books = books;
    }

    public static MatchRules fromYaml(InputStream yaml) throws IOException {
        var root = new ObjectMapper(new YAMLFactory()).readValue(yaml, RuleFile.class);
        var result = new EnumMap<ReconType, ToleranceRules>(ReconType.class);
        for (var type : ReconType.values()) {
            var r = root.reconTypes.get(type.name());
            if (r == null) throw new IllegalArgumentException("Missing rules for " + type);
            result.put(
                    type,
                    new ToleranceRules(
                            r.quantityAbsolute,
                            r.priceBasisPoints,
                            r.amountAbsolute,
                            r.amountRelative,
                            r.dateBusinessDays));
        }
        if (root.bookRules == null) throw new IllegalArgumentException("Missing bookRules");
        return new MatchRules(result, root.bookRules);
    }

    public BookTolerances books() {
        return books;
    }

    public ToleranceRules forType(ReconType type) {
        return rules.get(type);
    }

    private static final class RuleFile {
        public Map<String, Rule> reconTypes;
        public BookTolerances bookRules;
    }

    private static final class Rule {
        public BigDecimal quantityAbsolute, priceBasisPoints, amountAbsolute, amountRelative;
        public int dateBusinessDays;
        public BigDecimal currencyTolerance;
    }
}
