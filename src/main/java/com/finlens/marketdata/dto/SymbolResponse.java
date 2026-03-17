package com.finlens.marketdata.dto;

import com.finlens.marketdata.model.SymbolMaster;

public record SymbolResponse(
    String symbol,
    String isin,
    String companyName,
    String series,
    String industry,
    String sector,
    boolean isActive,
    boolean inNifty50,
    boolean inNifty100,
    boolean inNifty500
) {
    public static SymbolResponse from(SymbolMaster sm) {
        return new SymbolResponse(
            sm.getSymbol(), sm.getIsin(), sm.getCompanyName(), sm.getSeries(),
            sm.getIndustry(), sm.getSector(), sm.isActive(),
            sm.isInNifty50(), sm.isInNifty100(), sm.isInNifty500()
        );
    }
}
