package com.finlens.marketdata.ingestion;

import com.finlens.marketdata.kafka.CorporateActionsProducer;
import com.finlens.marketdata.model.ActionType;
import com.finlens.marketdata.repository.CorporateActionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDate;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CorporateActionsServiceTest {

    @Mock private NseClient nseClient;
    @Mock private CorporateActionRepository caRepository;
    @Mock private CorporateActionsProducer caProducer;

    private CorporateActionsService service;

    @BeforeEach
    void setUp() {
        service = new CorporateActionsService(nseClient, caRepository, caProducer);
    }

    @Test
    void detectActionType_dividend() {
        assertThat(service.detectActionType("Dividend Rs. 5 per share")).isEqualTo(ActionType.DIVIDEND);
        assertThat(service.detectActionType("Final Divd")).isEqualTo(ActionType.DIVIDEND);
    }

    @Test
    void detectActionType_bonus() {
        assertThat(service.detectActionType("Bonus 1:1")).isEqualTo(ActionType.BONUS);
    }

    @Test
    void detectActionType_split() {
        assertThat(service.detectActionType("Stock split 1:2")).isEqualTo(ActionType.SPLIT);
    }

    @Test
    void ingest_shouldProcessValidRows() {
        Map<String, Object> row = new HashMap<>();
        row.put("symbol", "INFY");
        row.put("purpose", "Dividend Rs. 10 per share");
        row.put("exDate", "15-Mar-2024");

        when(nseClient.fetchCorporateActions(any(), any(), any())).thenReturn(List.of(row));
        when(caRepository.findBySymbolAndActionTypeAndExDate(any(), any(), any())).thenReturn(Optional.empty());
        when(caRepository.save(any())).thenAnswer(i -> i.getArgument(0));
        when(caProducer.publishBatch(any())).thenReturn(1);
        doNothing().when(nseClient).warmSession();

        var result = service.ingest(30, LocalDate.of(2024, 3, 15));

        assertThat(result.get("fetched")).isEqualTo(1);
        assertThat(result.get("upserted")).isEqualTo(1);
    }
}
