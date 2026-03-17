package com.finlens.marketdata.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finlens.marketdata.config.AppProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.time.LocalDate;
import java.util.*;

@Component
@Slf4j
public class NseClient {

    private static final Map<Integer, String> MONTH_SHORT = Map.ofEntries(
        Map.entry(1, "JAN"), Map.entry(2, "FEB"), Map.entry(3, "MAR"), Map.entry(4, "APR"),
        Map.entry(5, "MAY"), Map.entry(6, "JUN"), Map.entry(7, "JUL"), Map.entry(8, "AUG"),
        Map.entry(9, "SEP"), Map.entry(10, "OCT"), Map.entry(11, "NOV"), Map.entry(12, "DEC")
    );

    private final WebClient webClient;
    private final AppProperties appProperties;
    private final ObjectMapper objectMapper;

    public NseClient(WebClient nseWebClient, AppProperties appProperties, ObjectMapper objectMapper) {
        this.webClient = nseWebClient;
        this.appProperties = appProperties;
        this.objectMapper = objectMapper;
    }

    private Retry buildRetry() {
        int maxRetries = appProperties.nse().maxRetries();
        double backoff = appProperties.nse().retryBackoffSeconds();
        return Retry.backoff(maxRetries, Duration.ofSeconds((long) backoff))
            .filter(throwable -> {
                if (throwable instanceof WebClientResponseException ex) {
                    return ex.getStatusCode().is5xxServerError();
                }
                return true;
            })
            .doBeforeRetry(retrySignal ->
                log.warn("NSE request retry {}/{}: {}", retrySignal.totalRetries() + 1, maxRetries,
                    retrySignal.failure().getMessage()));
    }

    public void warmSession() {
        try {
            webClient.get()
                .uri(appProperties.nse().baseUrl() + "/")
                .retrieve()
                .toBodilessEntity()
                .block(Duration.ofSeconds(appProperties.nse().requestTimeoutSeconds()));
            log.debug("NSE session warmed up");
        } catch (Exception e) {
            log.warn("NSE session warm-up failed: {} – continuing anyway", e.getMessage());
        }
    }

    public List<Map<String, String>> fetchEodBhavcopy(LocalDate tradeDate) {
        String monthShort = MONTH_SHORT.get(tradeDate.getMonthValue());
        String day = String.format("%02d", tradeDate.getDayOfMonth());
        String year = String.valueOf(tradeDate.getYear());
        String filename = "cm" + day + monthShort + year;
        String url = appProperties.nse().baseUrl()
            + "/content/historical/EQUITIES/" + year + "/" + monthShort + "/" + filename + "bhavcopy.csv";

        log.info("Fetching NSE bhavcopy for {}: {}", tradeDate, url);

        String csv = webClient.get()
            .uri(url)
            .retrieve()
            .bodyToMono(String.class)
            .retryWhen(buildRetry())
            .block(Duration.ofSeconds(appProperties.nse().requestTimeoutSeconds() * 4L));

        return parseBhavcopyCsv(csv != null ? csv : "");
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> fetchEquityMaster() {
        String url = appProperties.nse().apiBaseUrl() + "/equity-master";
        log.info("Fetching NSE equity master from {}", url);

        String json = webClient.get()
            .uri(url)
            .retrieve()
            .bodyToMono(String.class)
            .retryWhen(buildRetry())
            .block(Duration.ofSeconds(appProperties.nse().requestTimeoutSeconds() * 4L));

        try {
            Object parsed = objectMapper.readValue(json, Object.class);
            if (parsed instanceof List) return (List<Map<String, Object>>) parsed;
            if (parsed instanceof Map<?,?> m && m.containsKey("data"))
                return (List<Map<String, Object>>) m.get("data");
        } catch (Exception e) {
            log.error("Failed to parse equity master JSON: {}", e.getMessage());
        }
        return Collections.emptyList();
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> fetchCorporateActions(LocalDate fromDate, LocalDate toDate, String segment) {
        String url = appProperties.nse().apiBaseUrl() + "/corporates-corporateActions";
        java.time.format.DateTimeFormatter fmt = java.time.format.DateTimeFormatter.ofPattern("dd-MM-yyyy");
        String from = fromDate.format(fmt);
        String to = toDate.format(fmt);

        log.info("Fetching corporate actions {} -> {} (segment={})", fromDate, toDate, segment);

        String json = webClient.get()
            .uri(u -> u.path(url).queryParam("index", segment)
                .queryParam("from_date", from).queryParam("to_date", to).build())
            .retrieve()
            .bodyToMono(String.class)
            .retryWhen(buildRetry())
            .block(Duration.ofSeconds(appProperties.nse().requestTimeoutSeconds() * 4L));

        try {
            Object parsed = objectMapper.readValue(json, Object.class);
            if (parsed instanceof List) return (List<Map<String, Object>>) parsed;
            if (parsed instanceof Map<?,?> m && m.containsKey("data"))
                return (List<Map<String, Object>>) m.get("data");
        } catch (Exception e) {
            log.error("Failed to parse corporate actions JSON: {}", e.getMessage());
        }
        return Collections.emptyList();
    }

    @SuppressWarnings("unchecked")
    public List<String> fetchIndexConstituents(String indexName) {
        String url = appProperties.nse().apiBaseUrl() + "/equity-stockIndices";

        String json = webClient.get()
            .uri(u -> u.path(url).queryParam("index", indexName).build())
            .retrieve()
            .bodyToMono(String.class)
            .retryWhen(buildRetry())
            .block(Duration.ofSeconds(appProperties.nse().requestTimeoutSeconds() * 4L));

        try {
            Object parsed = objectMapper.readValue(json, Object.class);
            if (parsed instanceof Map<?,?> m && m.containsKey("data")) {
                List<Map<String, Object>> data = (List<Map<String, Object>>) m.get("data");
                return data.stream()
                    .filter(r -> r.containsKey("symbol"))
                    .map(r -> (String) r.get("symbol"))
                    .toList();
            }
        } catch (Exception e) {
            log.warn("Failed to parse index constituents for {}: {}", indexName, e.getMessage());
        }
        return Collections.emptyList();
    }

    List<Map<String, String>> parseBhavcopyCsv(String text) {
        List<Map<String, String>> rows = new ArrayList<>();
        if (text == null || text.isBlank()) return rows;
        String[] lines = text.strip().split("\\r?\\n");
        if (lines.length < 2) return rows;

        String[] headers = lines[0].split(",");
        for (int i = 0; i < headers.length; i++) headers[i] = headers[i].strip();

        for (int r = 1; r < lines.length; r++) {
            String[] parts = lines[r].split(",", -1);
            Map<String, String> row = new LinkedHashMap<>();
            for (int c = 0; c < headers.length && c < parts.length; c++) {
                row.put(headers[c], parts[c].strip());
            }
            rows.add(row);
        }
        return rows;
    }
}
