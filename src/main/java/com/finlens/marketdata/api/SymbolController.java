package com.finlens.marketdata.api;

import com.finlens.marketdata.dto.SymbolResponse;
import com.finlens.marketdata.model.SymbolMaster;
import com.finlens.marketdata.repository.SymbolMasterRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/symbols")
@RequiredArgsConstructor
public class SymbolController {

    private final SymbolMasterRepository symbolRepository;

    @GetMapping
    public List<SymbolResponse> listSymbols(
        @RequestParam(defaultValue = "true") boolean activeOnly,
        @RequestParam(defaultValue = "100") int limit,
        @RequestParam(defaultValue = "0") int offset
    ) {
        PageRequest page = PageRequest.of(offset / Math.max(limit, 1), limit);
        List<SymbolMaster> rows = activeOnly
            ? symbolRepository.findByIsActiveTrueOrderBySymbol(page)
            : symbolRepository.findAllByOrderBySymbol(page);
        return rows.stream().map(SymbolResponse::from).toList();
    }

    @GetMapping("/{symbol}")
    public ResponseEntity<SymbolResponse> getSymbol(@PathVariable String symbol) {
        return symbolRepository.findById(symbol.toUpperCase())
            .map(sm -> ResponseEntity.ok(SymbolResponse.from(sm)))
            .orElse(ResponseEntity.notFound().build());
    }
}
