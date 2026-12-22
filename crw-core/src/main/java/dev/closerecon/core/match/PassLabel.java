package dev.closerecon.core.match;

public enum PassLabel {
    NORM("norm"),
    P1("1"),
    P2("2"),
    P3("3"),
    P2B("2b"),
    P4("4"),
    P5("5"),
    BOOK("book"),
    COMPONENT("component");
    private final String csv;

    PassLabel(String csv) {
        this.csv = csv;
    }

    public String csv() {
        return csv;
    }
}
