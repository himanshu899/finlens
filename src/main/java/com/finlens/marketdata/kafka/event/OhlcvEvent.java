package com.finlens.marketdata.kafka.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public record OhlcvEvent(
    String eventId,
    String eventTime,
    String symbol,
    String tradeDate,
    BigDecimal open,
    BigDecimal high,
    BigDecimal low,
    BigDecimal close,
    Long volume,
    String series,
    BigDecimal prevClose,
    BigDecimal tradedValue,
    String isin,
    Long numberOfTrades
) {
    public static OhlcvEvent from(com.finlens.marketdata.model.OhlcvDaily r) {
        return OhlcvEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .eventTime(Instant.now().toString())
            .symbol(r.getSymbol())
            .tradeDate(r.getTradeDate().toString())
            .open(r.getOpen()).high(r.getHigh()).low(r.getLow()).close(r.getClose())
            .volume(r.getVolume())
            .series(r.getSeries()).prevClose(r.getPrevClose())
            .tradedValue(r.getTradedValue()).isin(r.getIsin())
            .numberOfTrades(r.getNumberOfTrades())
            .build();
    }
}
