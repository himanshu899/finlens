package com.finlens.marketdata.api;

import com.finlens.marketdata.model.SymbolMaster;
import com.finlens.marketdata.repository.SymbolMasterRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.domain.Pageable;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(SymbolController.class)
class SymbolControllerTest {

    @Autowired private MockMvc mockMvc;
    @MockBean private SymbolMasterRepository symbolRepository;

    @Test
    void listSymbols_returnsActiveSymbols() throws Exception {
        SymbolMaster sm = SymbolMaster.builder()
            .symbol("RELIANCE").isin("INE002A01018").companyName("Reliance Industries")
            .series("EQ").isActive(true).build();
        when(symbolRepository.findByIsActiveTrueOrderBySymbol(any(Pageable.class)))
            .thenReturn(List.of(sm));

        mockMvc.perform(get("/api/v1/symbols"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0].symbol").value("RELIANCE"));
    }

    @Test
    void getSymbol_returnsSymbol() throws Exception {
        SymbolMaster sm = SymbolMaster.builder()
            .symbol("INFY").isin("INE009A01021").companyName("Infosys Ltd").build();
        when(symbolRepository.findById("INFY")).thenReturn(Optional.of(sm));

        mockMvc.perform(get("/api/v1/symbols/INFY"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.symbol").value("INFY"));
    }

    @Test
    void getSymbol_returns404WhenNotFound() throws Exception {
        when(symbolRepository.findById("INVALID")).thenReturn(Optional.empty());

        mockMvc.perform(get("/api/v1/symbols/INVALID"))
            .andExpect(status().isNotFound());
    }
}
