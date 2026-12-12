package dev.closerecon.core.hash;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.Test;
import java.util.List;

class CanonicalJsonTest {
    @Test void canonicalJsonVectorUsesSortedKeysAndPlainDecimals() {
        assertThat(CanonicalJson.canonicalize("{\"b\":1.50,\"a\":[2,\"x\"],\"c\":null}"))
                .isEqualTo("{\"a\":[2,\"x\"],\"b\":1.5,\"c\":null}");
        assertThat(CanonicalJson.canonicalize("{\"z\":-0.000,\"a\":1e3}"))
                .isEqualTo("{\"a\":1000,\"z\":0}");
    }
    @Test void batchVectorAndEmptyBatchHashAreStable() {
        String a = ContentHash.sha256("{\"account_id\":\"A\",\"quantity\":1.5}");
        String b = ContentHash.sha256("{\"account_id\":\"B\",\"quantity\":2}");
        assertThat(a).isEqualTo("0a30a2f1cbfffbe9574a58c166568143986215dfe069162779618a2126038975");
        assertThat(b).isEqualTo("9156f48fe37c9abcaa48deb5138f4b702fa7d7b8c7749323cb80248751c9d466");
        assertThat(ContentHash.batch(List.of(new ContentHash.MessageDigestRow("00000000-0000-0000-0000-000000000002", b),
                new ContentHash.MessageDigestRow("00000000-0000-0000-0000-000000000001", a))))
                .isEqualTo("f875998bdc019a3964e525798036cce758c51e1f0352b368b61df8ddce75477b");
        assertThat(ContentHash.batch(List.of())).isEqualTo("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assertThat(ContentHash.payload(null)).isEqualTo(ContentHash.sha256("{}"));
    }
}
