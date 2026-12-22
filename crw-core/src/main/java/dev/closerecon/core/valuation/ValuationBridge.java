package dev.closerecon.core.valuation;

import java.math.BigDecimal;

public record ValuationBridge(
        String accountId, String securityId, String ccy, boolean available,
        BigDecimal mvIborUsd, BigDecimal mvAborUsd, BigDecimal qtyEffectUsd,
        BigDecimal priceEffectUsd, BigDecimal fxEffectUsd, BigDecimal unattributedUsd) {}
