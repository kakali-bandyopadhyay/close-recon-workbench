package dev.closerecon.core.signoff;

import dev.closerecon.core.model.ReconType;

import java.time.LocalDate;

public record CloseKey(String fundId, ReconType type, LocalDate asOfDate) {}
