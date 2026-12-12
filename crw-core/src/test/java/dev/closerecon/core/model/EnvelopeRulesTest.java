package dev.closerecon.core.model;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EnvelopeRulesTest {
    private static final UUID ORIGINAL=UUID.randomUUID();
    @Test void baseAndCorrectionActionRulesAreEnforced(){
        assertThat(EnvelopeRules.validForBatch(null,null,"BASE",1)).isTrue();
        assertThat(EnvelopeRules.validForBatch("ADD",null,"CORRECTION",2)).isTrue();
        assertThat(EnvelopeRules.validForBatch("REPLACE",ORIGINAL,"CORRECTION",2)).isTrue();
        assertThat(EnvelopeRules.validForBatch("CANCEL",ORIGINAL,"CORRECTION",2)).isTrue();
        assertThat(EnvelopeRules.validForBatch("ADD",null,"BASE",1)).isFalse();
        assertThat(EnvelopeRules.validForBatch(null,null,"CORRECTION",2)).isFalse();
        assertThat(EnvelopeRules.validForBatch("ADD",ORIGINAL,"CORRECTION",2)).isFalse();
        assertThat(EnvelopeRules.validForBatch("REPLACE",null,"CORRECTION",2)).isFalse();
        assertThat(EnvelopeRules.validForBatch("ADD",null,"BASE",2)).isFalse();
    }
}
