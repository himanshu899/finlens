package com.finlens.marketdata.api;

import com.finlens.marketdata.dto.OhlcvResponse;
import com.finlens.marketdata.repository.OhlcvDailyRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;

@RestController
@RequestMapping("/api/v1/ohlcv")
@RequiredArgsConstructor
public class OhlcvController {

    private final OhlcvDailyRepository ohlcvRepository;

    @GetMapping("/{symbol}")
    public ResponseEntity<List<OhlcvResponse>> getOhlcv(
        @PathVariable String symbol,
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate fromDate,
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate toDate
    ) {
        if (fromDate.isAfter(toDate))
            return ResponseEntity.badRequest().build();
        if (toDate.toEpochDay() - fromDate.toEpochDay() > 365)
            return ResponseEntity.badRequest().build();

        List<OhlcvResponse> rows = ohlcvRepository
            .findBySymbolAndTradeDateBetweenOrderByTradeDate(symbol.toUpperCase(), fromDate, toDate)
            .stream().map(OhlcvResponse::from).toList();
        return ResponseEntity.ok(rows);
    }

    @GetMapping
    public List<OhlcvResponse> listByDate(
        @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate tradeDate,
        @RequestParam(required = false) String series,
        @RequestParam(defaultValue = "500") int limit,
        @RequestParam(defaultValue = "0") int offset
    ) {
        List<OhlcvResponse> all;
        if (series != null && !series.isBlank()) {
            all = ohlcvRepository
                .findByTradeDateAndSeriesOrderBySymbol(tradeDate, series.toUpperCase())
                .stream().map(OhlcvResponse::from).toList();
        } else {
            all = ohlcvRepository
                .findByTradeDateOrderBySymbol(tradeDate)
                .stream().map(OhlcvResponse::from).toList();
        }
        int end = Math.min(offset + limit, all.size());
        return offset >= all.size() ? List.of() : all.subList(offset, end);
    }
}
