package com.finlens.marketdata.kafka.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public record CorporateActionEvent(
    String eventId,
    String eventTime,
    String symbol,
    String actionType,
    String exDate,
    String isin,
    BigDecimal ratioNumerator,
    BigDecimal ratioDenominator,
    BigDecimal dividendAmount,
    String remarks
) {
    public static CorporateActionEvent from(com.finlens.marketdata.model.CorporateAction ca) {
        return CorporateActionEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .eventTime(Instant.now().toString())
            .symbol(ca.getSymbol()).actionType(ca.getActionType().name())
            .exDate(ca.getExDate().toString()).isin(ca.getIsin())
            .ratioNumerator(ca.getRatioNumerator()).ratioDenominator(ca.getRatioDenominator())
            .dividendAmount(ca.getDividendAmount()).remarks(ca.getRemarks())
            .build();
    }
}
