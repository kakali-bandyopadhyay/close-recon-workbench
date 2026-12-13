package dev.closerecon.core.match;

import dev.closerecon.core.calendar.BusinessCalendar;

public record MatchContext(MatchRules rules, SecurityXref xref, BusinessCalendar calendar) { }
