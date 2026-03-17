package com.finlens.marketdata.api;

import com.finlens.marketdata.ingestion.CorporateActionsService;
import com.finlens.marketdata.ingestion.EodIngestionService;
import com.finlens.marketdata.ingestion.SymbolSyncService;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/v1/ingest")
@RequiredArgsConstructor
public class IngestController {

    private final EodIngestionService eodIngestionService;
    private final SymbolSyncService symbolSyncService;
    private final CorporateActionsService corporateActionsService;

    @PostMapping("/eod")
    public Map<String, Object> triggerEod(
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate tradeDate,
        @RequestParam(defaultValue = "EQ,BE,BL") String series
    ) {
        Set<String> seriesFilter = Arrays.stream(series.split(","))
            .map(String::strip).map(String::toUpperCase)
            .filter(s -> !s.isEmpty()).collect(Collectors.toSet());
        return eodIngestionService.ingest(tradeDate, seriesFilter.isEmpty() ? null : seriesFilter);
    }

    @PostMapping("/symbols")
    public Map<String, Object> triggerSymbolSync() {
        return symbolSyncService.sync();
    }

    @PostMapping("/corporate-actions")
    public Map<String, Object> triggerCorporateActions(
        @RequestParam(defaultValue = "30") int lookbackDays
    ) {
        return corporateActionsService.ingest(lookbackDays, null);
    }
}
