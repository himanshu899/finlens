package com.finlens.marketdata.dto;

import com.finlens.marketdata.model.ActionType;
import com.finlens.marketdata.model.CorporateAction;
import java.math.BigDecimal;
import java.time.LocalDate;

public record CorporateActionResponse(
    Long id,
    String symbol,
    String isin,
    String series,
    ActionType actionType,
    LocalDate exDate,
    LocalDate recordDate,
    LocalDate paymentDate,
    BigDecimal ratioNumerator,
    BigDecimal ratioDenominator,
    BigDecimal dividendAmount,
    String remarks
) {
    public static CorporateActionResponse from(CorporateAction ca) {
        return new CorporateActionResponse(
            ca.getId(), ca.getSymbol(), ca.getIsin(), ca.getSeries(),
            ca.getActionType(), ca.getExDate(), ca.getRecordDate(), ca.getPaymentDate(),
            ca.getRatioNumerator(), ca.getRatioDenominator(), ca.getDividendAmount(),
            ca.getRemarks()
        );
    }
}
