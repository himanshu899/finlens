package com.finlens.marketdata.dto;

import com.finlens.marketdata.model.OhlcvDaily;
import java.math.BigDecimal;
import java.time.LocalDate;

public record OhlcvResponse(
    String symbol,
    LocalDate tradeDate,
    BigDecimal open,
    BigDecimal high,
    BigDecimal low,
    BigDecimal close,
    Long volume,
    BigDecimal prevClose,
    BigDecimal tradedValue,
    String series,
    String isin,
    Long numberOfTrades,
    Long deliverableVolume,
    BigDecimal deliveryPct
) {
    public static OhlcvResponse from(OhlcvDaily r) {
        return new OhlcvResponse(
            r.getSymbol(), r.getTradeDate(),
            r.getOpen(), r.getHigh(), r.getLow(), r.getClose(), r.getVolume(),
            r.getPrevClose(), r.getTradedValue(), r.getSeries(), r.getIsin(),
            r.getNumberOfTrades(), r.getDeliverableVolume(), r.getDeliveryPct()
        );
    }
}
