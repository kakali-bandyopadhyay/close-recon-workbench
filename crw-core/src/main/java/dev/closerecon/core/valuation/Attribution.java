package dev.closerecon.core.valuation;

import static java.math.BigDecimal.ZERO;
import static java.math.MathContext.DECIMAL128;

import dev.closerecon.core.match.BookKey;
import java.math.BigDecimal;

public final class Attribution {
    private Attribution() {}

    /** Apply quantity, price and FX in that order, starting from ABOR market value. */
    public static ValuationBridge bridge(BookKey key, BigDecimal qi, BigDecimal qa,
            BigDecimal pi, BigDecimal pa, BigDecimal fi, BigDecimal fa,
            boolean qtyBreak, boolean priceBreak, boolean fxBreak) {
        var valueI = qi.multiply(pi, DECIMAL128);
        var valueA = qa.multiply(pa, DECIMAL128);
        var qty = quantityEffect(qi.subtract(qa, DECIMAL128), pa, fa);
        var price = qi.multiply(pi.subtract(pa, DECIMAL128), DECIMAL128).multiply(fa, DECIMAL128);
        var fx = valueI.multiply(fi.subtract(fa, DECIMAL128), DECIMAL128);
        var unattributed = (qtyBreak ? ZERO : qty)
                .add(priceBreak ? ZERO : price, DECIMAL128).add(fxBreak ? ZERO : fx, DECIMAL128);
        return new ValuationBridge(key.account(), key.security(), key.ccy(), true,
                valueI.multiply(fi, DECIMAL128), valueA.multiply(fa, DECIMAL128),
                qty, price, fx, unattributed);
    }

    static BigDecimal quantityEffect(BigDecimal quantity, BigDecimal price, BigDecimal fx) {
        return quantity.multiply(price, DECIMAL128).multiply(fx, DECIMAL128);
    }
}
