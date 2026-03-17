package com.finlens.marketdata.kafka.event;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Builder;

import java.time.Instant;
import java.util.UUID;

@Builder
@JsonInclude(JsonInclude.Include.NON_NULL)
public record SymbolMasterEvent(
    String eventId,
    String eventTime,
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
    public static SymbolMasterEvent from(com.finlens.marketdata.model.SymbolMaster sm) {
        return SymbolMasterEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .eventTime(Instant.now().toString())
            .symbol(sm.getSymbol()).isin(sm.getIsin())
            .companyName(sm.getCompanyName()).series(sm.getSeries())
            .industry(sm.getIndustry()).sector(sm.getSector())
            .isActive(sm.isActive())
            .inNifty50(sm.isInNifty50()).inNifty100(sm.isInNifty100()).inNifty500(sm.isInNifty500())
            .build();
    }
}
