package com.finlens.marketdata.scheduler;

import com.finlens.marketdata.ingestion.CorporateActionsService;
import com.finlens.marketdata.ingestion.EodIngestionService;
import com.finlens.marketdata.ingestion.SymbolSyncService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.Set;

@Component
@Slf4j
@RequiredArgsConstructor
public class IngestionScheduler {

    private final EodIngestionService eodIngestionService;
    private final SymbolSyncService symbolSyncService;
    private final CorporateActionsService corporateActionsService;

    @Scheduled(cron = "${app.scheduler.eod-cron}", zone = "${app.scheduler.timezone}")
    public void runEodIngestion() {
        log.info("[scheduler] EOD ingestion triggered for {}", LocalDate.now());
        try {
            var result = eodIngestionService.ingest(LocalDate.now(), Set.of("EQ", "BE", "BL"));
            log.info("[scheduler] EOD ingestion result: {}", result);
        } catch (Exception e) {
            log.error("[scheduler] EOD ingestion failed: {}", e.getMessage(), e);
        }
    }

    @Scheduled(cron = "${app.scheduler.symbol-sync-cron}", zone = "${app.scheduler.timezone}")
    public void runSymbolSync() {
        log.info("[scheduler] Symbol master sync triggered");
        try {
            var result = symbolSyncService.sync();
            log.info("[scheduler] Symbol sync result: {}", result);
        } catch (Exception e) {
            log.error("[scheduler] Symbol sync failed: {}", e.getMessage(), e);
        }
    }

    @Scheduled(cron = "${app.scheduler.corporate-actions-cron}", zone = "${app.scheduler.timezone}")
    public void runCorporateActions() {
        log.info("[scheduler] Corporate actions ingestion triggered");
        try {
            var result = corporateActionsService.ingest(30, null);
            log.info("[scheduler] Corporate actions result: {}", result);
        } catch (Exception e) {
            log.error("[scheduler] Corporate actions failed: {}", e.getMessage(), e);
        }
    }
}
