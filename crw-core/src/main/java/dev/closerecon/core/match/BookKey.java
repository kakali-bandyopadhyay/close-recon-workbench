package dev.closerecon.core.match;

import dev.closerecon.core.model.FeedRecord;

import java.util.Comparator;
import java.util.Optional;

/** One account, canonical security and currency within a fund and close date. */
public record BookKey(String account, String security, String ccy) implements Comparable<BookKey> {
    private static final Comparator<BookKey> ORDER = Comparator.comparing(BookKey::account)
            .thenComparing(BookKey::security).thenComparing(BookKey::ccy);

    public static BookKey internal(FeedRecord feed) {
        return new BookKey(feed.accountId(), feed.securityId(), feed.currency());
    }

    public static Optional<BookKey> external(FeedRecord feed, SecurityXref xref) {
        return xref.resolve(feed.source().name(), feed.securityId())
                .map(id -> new BookKey(feed.accountId(), id, feed.currency()));
    }

    @Override
    public int compareTo(BookKey other) {
        return ORDER.compare(this, other);
    }
}
