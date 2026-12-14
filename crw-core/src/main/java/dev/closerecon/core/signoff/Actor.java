package dev.closerecon.core.signoff;

public record Actor(String userId, Role role) {
    public static Actor system() {
        return new Actor("SYSTEM", Role.SYSTEM);
    }
}
