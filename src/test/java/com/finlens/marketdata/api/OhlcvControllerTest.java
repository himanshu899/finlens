package com.finlens.marketdata.api;

import com.finlens.marketdata.model.OhlcvDaily;
import com.finlens.marketdata.repository.OhlcvDailyRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(OhlcvController.class)
class OhlcvControllerTest {

    @Autowired private MockMvc mockMvc;
    @MockBean private OhlcvDailyRepository ohlcvRepository;

    @Test
    void getOhlcv_returnsData() throws Exception {
        OhlcvDaily bar = OhlcvDaily.builder()
            .symbol("RELIANCE").tradeDate(LocalDate.of(2024, 3, 15))
            .open(new BigDecimal("2500")).high(new BigDecimal("2550"))
            .low(new BigDecimal("2490")).close(new BigDecimal("2530"))
            .volume(1000000L)
            .build();
        when(ohlcvRepository.findBySymbolAndTradeDateBetweenOrderByTradeDate(
            eq("RELIANCE"), any(), any()))
            .thenReturn(List.of(bar));

        mockMvc.perform(get("/api/v1/ohlcv/RELIANCE")
                .param("fromDate", "2024-03-01").param("toDate", "2024-03-31"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0].symbol").value("RELIANCE"))
            .andExpect(jsonPath("$[0].close").value(2530));
    }

    @Test
    void getOhlcv_returnsBadRequestWhenDateRangeExceeds365Days() throws Exception {
        mockMvc.perform(get("/api/v1/ohlcv/RELIANCE")
                .param("fromDate", "2022-01-01").param("toDate", "2024-01-01"))
            .andExpect(status().isBadRequest());
    }
}
