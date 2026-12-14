package dev.closerecon.core.ageing;

public enum AgeBucket {
    B0_1("0\u20131"),
    B2_5("2\u20135"),
    B6_10("6\u201310"),
    B11_30("11\u201330"),
    B30_PLUS(">30");
    private final String label;

    AgeBucket(String label) {
        this.label = label;
    }

    public String label() {
        return label;
    }

    public static AgeBucket of(long age) {
        if (age < 0) throw new IllegalArgumentException("age cannot be negative");
        if (age <= 1) return B0_1;
        if (age <= 5) return B2_5;
        if (age <= 10) return B6_10;
        if (age <= 30) return B11_30;
        return B30_PLUS;
    }
}
