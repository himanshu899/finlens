package com.finlens.marketdata.ingestion;

import com.finlens.marketdata.kafka.CorporateActionsProducer;
import com.finlens.marketdata.model.ActionType;
import com.finlens.marketdata.model.CorporateAction;
import com.finlens.marketdata.repository.CorporateActionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
@Slf4j
@RequiredArgsConstructor
public class CorporateActionsService {

    private static final Pattern RATIO_PATTERN =
        Pattern.compile("(\\d+(?:\\.\\d+)?)\\s*:\\s*(\\d+(?:\\.\\d+)?)");
    private static final Pattern DIVIDEND_PATTERN =
        Pattern.compile("(?:rs\\.?|inr|\\u20b9)\\s*([\\d,]+(?:\\.\\d+)?)", Pattern.CASE_INSENSITIVE);

    private final NseClient nseClient;
    private final CorporateActionRepository caRepository;
    private final CorporateActionsProducer caProducer;

    @Transactional
    public Map<String, Object> ingest(int lookbackDays, LocalDate toDate) {
        if (toDate == null) toDate = LocalDate.now();
        LocalDate fromDate = toDate.minusDays(lookbackDays);

        log.info("Corporate actions ingestion: {} -> {}", fromDate, toDate);
        nseClient.warmSession();
        List<Map<String, Object>> rawRows = nseClient.fetchCorporateActions(fromDate, toDate, "equities");

        List<CorporateAction> records = new ArrayList<>();
        int skipped = 0;
        for (Map<String, Object> row : rawRows) {
            CorporateAction ca = mapRow(row);
            if (ca == null) { skipped++; } else { records.add(ca); }
        }

        int upserted = upsertAll(records);
        int published = caProducer.publishBatch(records);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("from_date", fromDate.toString());
        result.put("to_date", toDate.toString());
        result.put("fetched", rawRows.size());
        result.put("upserted", upserted);
        result.put("skipped", skipped);
        result.put("published", published);
        log.info("Corporate actions ingestion complete: {}", result);
        return result;
    }

    private int upsertAll(List<CorporateAction> records) {
        if (records.isEmpty()) return 0;
        for (CorporateAction ca : records) {
            caRepository.findBySymbolAndActionTypeAndExDate(ca.getSymbol(), ca.getActionType(), ca.getExDate())
                .ifPresentOrElse(
                    existing -> {
                        existing.setIsin(ca.getIsin());
                        existing.setSeries(ca.getSeries());
                        existing.setRecordDate(ca.getRecordDate());
                        existing.setPaymentDate(ca.getPaymentDate());
                        existing.setRatioNumerator(ca.getRatioNumerator());
                        existing.setRatioDenominator(ca.getRatioDenominator());
                        existing.setDividendAmount(ca.getDividendAmount());
                        existing.setRemarks(ca.getRemarks());
                        caRepository.save(existing);
                    },
                    () -> caRepository.save(ca)
                );
        }
        return records.size();
    }

    private CorporateAction mapRow(Map<String, Object> row) {
        String symbol = getString(row, "symbol", "SYMBOL");
        if (symbol == null || symbol.isBlank()) return null;

        String purpose = getString(row, "purpose", "subject", "PURPOSE");
        if (purpose == null || purpose.isBlank()) return null;

        String exDateStr = getString(row, "exDate", "ex_date", "EX DATE");
        LocalDate exDate = parseDate(exDateStr);
        if (exDate == null) {
            log.debug("Skipping CA with no ex_date: symbol={}", symbol);
            return null;
        }

        ActionType actionType = detectActionType(purpose);
        BigDecimal ratioNum = null, ratioDen = null, dividendAmt = null;

        if (actionType == ActionType.BONUS || actionType == ActionType.SPLIT) {
            Matcher m = RATIO_PATTERN.matcher(purpose);
            if (m.find()) {
                ratioNum = new BigDecimal(m.group(1));
                ratioDen = new BigDecimal(m.group(2));
            }
        } else if (actionType == ActionType.DIVIDEND) {
            Matcher m = DIVIDEND_PATTERN.matcher(purpose);
            if (m.find()) {
                try { dividendAmt = new BigDecimal(m.group(1).replace(",", "")); }
                catch (Exception ignored) {}
            }
        }

        return CorporateAction.builder()
            .symbol(symbol)
            .isin(getString(row, "isin", "ISIN"))
            .series(getString(row, "series", "SERIES"))
            .actionType(actionType)
            .exDate(exDate)
            .recordDate(parseDate(getString(row, "recordDate", "record_date")))
            .paymentDate(parseDate(getString(row, "bcStartDate", "payment_date")))
            .ratioNumerator(ratioNum)
            .ratioDenominator(ratioDen)
            .dividendAmount(dividendAmt)
            .remarks(purpose.length() > 2000 ? purpose.substring(0, 2000) : purpose)
            .build();
    }

    ActionType detectActionType(String purpose) {
        String upper = purpose.toUpperCase();
        if (upper.contains("DIVIDEND") || upper.contains("DIVD")) return ActionType.DIVIDEND;
        if (upper.contains("BONUS")) return ActionType.BONUS;
        if (upper.contains("SPLIT") || upper.contains("STOCK SUBDIVISION")) return ActionType.SPLIT;
        if (upper.contains("RIGHTS") || upper.contains("RIGHT")) return ActionType.RIGHTS;
        if (upper.contains("DEMERGER") || upper.contains("SPIN-OFF") || upper.contains("SPINOFF")) return ActionType.DEMERGER;
        if (upper.contains("MERGER") || upper.contains("AMALGAMATION")) return ActionType.MERGER;
        if (upper.contains("NAME CHANGE") || upper.contains("NAMECHANGE")) return ActionType.NAME_CHANGE;
        return ActionType.OTHER;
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
            DateTimeFormatter.ofPattern("dd-MM-yyyy"),
            DateTimeFormatter.ISO_LOCAL_DATE
        );
        for (DateTimeFormatter fmt : fmts) {
            try { return LocalDate.parse(value.strip(), fmt); } catch (Exception ignored) {}
        }
        return null;
    }
}
