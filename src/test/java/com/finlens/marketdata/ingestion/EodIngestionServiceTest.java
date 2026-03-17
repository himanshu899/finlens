package com.finlens.marketdata.ingestion;

import com.finlens.marketdata.kafka.OhlcvProducer;
import com.finlens.marketdata.model.OhlcvDaily;
import com.finlens.marketdata.repository.OhlcvDailyRepository;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EodIngestionServiceTest {

    @Mock private NseClient nseClient;
    @Mock private OhlcvDailyRepository ohlcvRepository;
    @Mock private OhlcvProducer ohlcvProducer;
    @Mock private EntityManager entityManager;

    private EodIngestionService service;

    @BeforeEach
    void setUp() {
        service = new EodIngestionService(nseClient, ohlcvRepository, ohlcvProducer, entityManager);
    }

    @Test
    void ingest_shouldProcessValidRows() {
        LocalDate date = LocalDate.of(2024, 3, 15);
        Map<String, String> row = Map.of(
            "SYMBOL", "RELIANCE", "SERIES", "EQ",
            "OPEN", "2500.00", "HIGH", "2550.00", "LOW", "2490.00", "CLOSE", "2530.00",
            "TOTTRDQTY", "1000000", "ISIN", "INE002A01018"
        );
        when(nseClient.fetchEodBhavcopy(date)).thenReturn(List.of(row));
        when(ohlcvProducer.publishBatch(any())).thenReturn(1);
        doNothing().when(nseClient).warmSession();
        doNothing().when(ohlcvRepository).upsert(any(), any(), any(), any(), any(), any(), any(), anyLong(), any(), any(), any(), any(), any(), any());

        Map<String, Object> result = service.ingest(date, Set.of("EQ"));

        assertThat(result.get("fetched")).isEqualTo(1);
        assertThat(result.get("skipped")).isEqualTo(0);
    }

    @Test
    void ingest_shouldSkipRowsNotMatchingSeriesFilter() {
        LocalDate date = LocalDate.of(2024, 3, 15);
        Map<String, String> row = Map.of(
            "SYMBOL", "TEST", "SERIES", "SM",
            "OPEN", "100", "HIGH", "110", "LOW", "90", "CLOSE", "105",
            "TOTTRDQTY", "500"
        );
        when(nseClient.fetchEodBhavcopy(date)).thenReturn(List.of(row));
        doNothing().when(nseClient).warmSession();

        Map<String, Object> result = service.ingest(date, Set.of("EQ"));

        assertThat(result.get("fetched")).isEqualTo(1);
        assertThat(result.get("skipped")).isEqualTo(1);
        verifyNoInteractions(ohlcvRepository);
    }

    @Test
    void ingest_shouldSkipMalformedRows() {
        LocalDate date = LocalDate.of(2024, 3, 15);
        Map<String, String> row = Map.of("SYMBOL", "BAD", "SERIES", "EQ", "OPEN", "not_a_number");
        when(nseClient.fetchEodBhavcopy(date)).thenReturn(List.of(row));
        doNothing().when(nseClient).warmSession();

        Map<String, Object> result = service.ingest(date, Set.of("EQ"));

        assertThat(result.get("skipped")).isEqualTo(1);
    }
}
