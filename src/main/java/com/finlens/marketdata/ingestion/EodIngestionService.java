package com.finlens.marketdata.ingestion;

import com.finlens.marketdata.kafka.OhlcvProducer;
import com.finlens.marketdata.model.OhlcvDaily;
import com.finlens.marketdata.repository.OhlcvDailyRepository;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;

@Service
@Slf4j
@RequiredArgsConstructor
public class EodIngestionService {

    private final NseClient nseClient;
    private final OhlcvDailyRepository ohlcvRepository;
    private final OhlcvProducer ohlcvProducer;
    private final EntityManager entityManager;

    @Transactional
    public Map<String, Object> ingest(LocalDate tradeDate, Set<String> seriesFilter) {
        long startMs = System.currentTimeMillis();
        log.info("EOD ingestion starting for {}", tradeDate);

        nseClient.warmSession();
        List<Map<String, String>> rawRows = nseClient.fetchEodBhavcopy(tradeDate);
        int fetched = rawRows.size();

        List<OhlcvDaily> records = new ArrayList<>();
        int skipped = 0;

        for (Map<String, String> row : rawRows) {
            String series = row.getOrDefault("SERIES", "").strip();
            if (seriesFilter != null && !seriesFilter.isEmpty() && !seriesFilter.contains(series)) {
                skipped++;
                continue;
            }
            OhlcvDaily record = mapBhavcopRow(row, tradeDate);
            if (record == null) {
                skipped++;
            } else {
                records.add(record);
            }
        }

        int ingested = upsertAll(records);
        int published = ohlcvProducer.publishBatch(records);

        double elapsed = (System.currentTimeMillis() - startMs) / 1000.0;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("trade_date", tradeDate.toString());
        result.put("fetched", fetched);
        result.put("ingested", ingested);
        result.put("skipped", skipped);
        result.put("published", published);
        result.put("elapsed_seconds", Math.round(elapsed * 100.0) / 100.0);
        log.info("EOD ingestion complete for {}: {}", tradeDate, result);
        return result;
    }

    @Transactional
    public int upsertAll(List<OhlcvDaily> records) {
        if (records.isEmpty()) return 0;
        for (OhlcvDaily r : records) {
            ohlcvRepository.upsert(
                r.getSymbol(), r.getTradeDate(),
                r.getOpen(), r.getHigh(), r.getLow(), r.getClose(), r.getPrevClose(),
                r.getVolume() != null ? r.getVolume() : 0L,
                r.getTradedValue(), r.getSeries(), r.getIsin(),
                r.getNumberOfTrades(), r.getDeliverableVolume(), r.getDeliveryPct()
            );
        }
        return records.size();
    }

    private OhlcvDaily mapBhavcopRow(Map<String, String> row, LocalDate tradeDate) {
        String symbol = row.getOrDefault("SYMBOL", "").strip();
        if (symbol.isEmpty()) return null;
        try {
            BigDecimal open  = parseBd(row.get("OPEN"));
            BigDecimal high  = parseBd(row.get("HIGH"));
            BigDecimal low   = parseBd(row.get("LOW"));
            BigDecimal close = parseBd(row.get("CLOSE"));
            if (open == null || high == null || low == null || close == null) return null;
            long volume = parseLong(row.get("TOTTRDQTY"));

            return OhlcvDaily.builder()
                .symbol(symbol)
                .tradeDate(tradeDate)
                .open(open).high(high).low(low).close(close)
                .prevClose(parseBd(row.get("PREVCLOSE")))
                .volume(volume)
                .tradedValue(parseBd(row.get("TOTTRDVAL")))
                .series(emptyToNull(row.get("SERIES")))
                .isin(emptyToNull(row.get("ISIN")))
                .numberOfTrades(parseLongOrNull(row.get("TOTALTRADES")))
                .deliverableVolume(parseLongOrNull(row.get("DELIV_QTY")))
                .deliveryPct(parseBd(row.get("DELIV_PER")))
                .build();
        } catch (Exception e) {
            log.debug("Skipping malformed bhavcopy row for symbol={}: {}", symbol, e.getMessage());
            return null;
        }
    }

    private BigDecimal parseBd(String v) {
        if (v == null || v.isBlank() || v.equals("-")) return null;
        try { return new BigDecimal(v.replace(",", "")); }
        catch (NumberFormatException e) { return null; }
    }

    private long parseLong(String v) {
        if (v == null || v.isBlank()) return 0L;
        try { return (long) Double.parseDouble(v.replace(",", "")); }
        catch (NumberFormatException e) { return 0L; }
    }

    private Long parseLongOrNull(String v) {
        if (v == null || v.isBlank() || v.equals("-")) return null;
        try { return (long) Double.parseDouble(v.replace(",", "")); }
        catch (NumberFormatException e) { return null; }
    }

    private String emptyToNull(String v) {
        return (v == null || v.isBlank() || v.equals("-")) ? null : v;
    }
}
