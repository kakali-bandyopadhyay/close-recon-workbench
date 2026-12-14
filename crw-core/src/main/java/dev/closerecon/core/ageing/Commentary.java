package dev.closerecon.core.ageing;

import java.time.LocalDate;

public record Commentary(String breakKey, LocalDate asOfDate, String actor, String text) {}
