package com.finlens.marketdata.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finlens.marketdata.config.AppProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(MockitoExtension.class)
class NseClientTest {

    @Mock
    private WebClient webClient;

    private NseClient nseClient;

    @BeforeEach
    void setUp() {
        nseClient = createTestClient();
    }

    private NseClient createTestClient() {
        AppProperties.NseProperties nseProp = new AppProperties.NseProperties(
            "https://www.nseindia.com", "https://www.nseindia.com/api",
            30, 3, 1.5, 2.0
        );
        AppProperties props = new AppProperties(
            nseProp,
            new AppProperties.KafkaTopicProperties("market.nse.ohlcv", "market.nse.symbol_master", "market.nse.corporate_actions"),
            new AppProperties.SchedulerProperties("0 30 18 * * MON-FRI", "0 0 8 * * MON-FRI", "0 0 9 * * MON-FRI", "Asia/Kolkata")
        );
        return new NseClient(webClient, props, new ObjectMapper());
    }

    @Test
    void parseBhavcopyCsv_shouldParseValidCsv() {
        String csv = "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,PREVCLOSE,TOTTRDQTY,ISIN\n"
            + "RELIANCE,EQ,2500.00,2550.00,2490.00,2530.00,2499.00,1000000,INE002A01018\n";

        List<Map<String, String>> rows = nseClient.parseBhavcopyCsv(csv);

        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("SYMBOL", "RELIANCE");
        assertThat(rows.get(0)).containsEntry("CLOSE", "2530.00");
    }

    @Test
    void parseBhavcopyCsv_shouldReturnEmptyForEmptyInput() {
        List<Map<String, String>> rows = nseClient.parseBhavcopyCsv("");
        assertThat(rows).isEmpty();
    }
}
