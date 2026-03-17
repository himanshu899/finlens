package com.finlens.marketdata.ingestion;

import com.finlens.marketdata.kafka.SymbolProducer;
import com.finlens.marketdata.model.SymbolMaster;
import com.finlens.marketdata.repository.SymbolMasterRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
@Slf4j
@RequiredArgsConstructor
public class SymbolSyncService {

    private final NseClient nseClient;
    private final SymbolMasterRepository symbolRepository;
    private final SymbolProducer symbolProducer;

    @Transactional
    public Map<String, Object> sync() {
        log.info("Symbol master sync starting");
        nseClient.warmSession();

        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

        CompletableFuture<List<Map<String, Object>>> masterFuture =
            CompletableFuture.supplyAsync(nseClient::fetchEquityMaster, executor);
        CompletableFuture<List<String>> n50Future =
            CompletableFuture.supplyAsync(() -> safeIndexFetch("NIFTY 50"), executor);
        CompletableFuture<List<String>> n100Future =
            CompletableFuture.supplyAsync(() -> safeIndexFetch("NIFTY 100"), executor);
        CompletableFuture<List<String>> n500Future =
            CompletableFuture.supplyAsync(() -> safeIndexFetch("NIFTY 500"), executor);

        List<Map<String, Object>> equityRows;
        Set<String> nifty50Set, nifty100Set, nifty500Set;
        try {
            equityRows = masterFuture.join();
            nifty50Set = new HashSet<>(n50Future.join());
            nifty100Set = new HashSet<>(n100Future.join());
            nifty500Set = new HashSet<>(n500Future.join());
        } catch (Exception e) {
            log.error("Failed to fetch equity master: {}", e.getMessage());
            return Map.of("status", "error", "error", e.getMessage());
        } finally {
            executor.shutdown();
        }

        List<SymbolMaster> records = new ArrayList<>();
        int skipped = 0;
        for (Map<String, Object> row : equityRows) {
            SymbolMaster sm = mapEquityRow(row, nifty50Set, nifty100Set, nifty500Set);
            if (sm == null) { skipped++; } else { records.add(sm); }
        }

        int upserted = upsertAll(records);
        int published = symbolProducer.publishBatch(records);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", "ok");
        result.put("fetched", equityRows.size());
        result.put("upserted", upserted);
        result.put("skipped", skipped);
        result.put("published", published);
        result.put("nifty50_count", nifty50Set.size());
        result.put("nifty100_count", nifty100Set.size());
        result.put("nifty500_count", nifty500Set.size());
        log.info("Symbol master sync complete: {}", result);
        return result;
    }

    private List<String> safeIndexFetch(String indexName) {
        try { return nseClient.fetchIndexConstituents(indexName); }
        catch (Exception e) { log.warn("Could not fetch {} constituents: {}", indexName, e.getMessage()); return List.of(); }
    }

    private int upsertAll(List<SymbolMaster> records) {
        if (records.isEmpty()) return 0;
        for (SymbolMaster sm : records) {
            symbolRepository.findById(sm.getSymbol()).ifPresentOrElse(
                existing -> {
                    existing.setIsin(sm.getIsin());
                    existing.setCompanyName(sm.getCompanyName());
                    existing.setSeries(sm.getSeries());
                    existing.setIndustry(sm.getIndustry());
                    existing.setMacroSector(sm.getMacroSector());
                    existing.setSector(sm.getSector());
                    existing.setBasicIndustry(sm.getBasicIndustry());
                    existing.setDateOfListing(sm.getDateOfListing());
                    existing.setActive(sm.isActive());
                    existing.setInNifty50(sm.isInNifty50());
                    existing.setInNifty100(sm.isInNifty100());
                    existing.setInNifty500(sm.isInNifty500());
                    symbolRepository.save(existing);
                },
                () -> symbolRepository.save(sm)
            );
        }
        return records.size();
    }

    private SymbolMaster mapEquityRow(Map<String, Object> row, Set<String> n50, Set<String> n100, Set<String> n500) {
        String symbol = getString(row, "symbol", "SYMBOL");
        if (symbol == null || symbol.isBlank()) return null;

        return SymbolMaster.builder()
            .symbol(symbol)
            .isin(getString(row, "isin", "ISIN"))
            .companyName(getString(row, "companyName", "NAME OF COMPANY"))
            .series(getString(row, "series", "SERIES"))
            .industry(getString(row, "industry"))
            .macroSector(getString(row, "macroSector"))
            .sector(getString(row, "sector"))
            .basicIndustry(getString(row, "basicIndustry"))
            .dateOfListing(parseDate(getString(row, "listingDate", "DATE OF LISTING")))
            .isActive(true)
            .inNifty50(n50.contains(symbol))
            .inNifty100(n100.contains(symbol))
            .inNifty500(n500.contains(symbol))
            .build();
    }

    private String getString(Map<String, Object> row, String... keys) {
        for (String key : keys) {
            Object v = row.get(key);
            if (v instanceof String s && !s.isBlank()) return s.strip();
        }
        return null;
    }

    private LocalDate parseDate(String value) {
        if (value == null || value.isBlank()) return null;
        List<DateTimeFormatter> fmts = List.of(
            DateTimeFormatter.ofPattern("dd-MMM-yyyy", Locale.ENGLISH),
            DateTimeFormatter.ofPattern("dd/MM/yyyy"),
            DateTimeFormatter.ISO_LOCAL_DATE
        );
        for (DateTimeFormatter fmt : fmts) {
            try { return LocalDate.parse(value.strip(), fmt); } catch (Exception ignored) {}
        }
        return null;
    }
}
