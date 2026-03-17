package com.finlens.marketdata.api;

import com.finlens.marketdata.dto.CorporateActionResponse;
import com.finlens.marketdata.model.ActionType;
import com.finlens.marketdata.repository.CorporateActionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.PageRequest;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;

@RestController
@RequestMapping("/api/v1/corporate-actions")
@RequiredArgsConstructor
public class CorporateActionsController {

    private final CorporateActionRepository caRepository;

    @GetMapping
    public List<CorporateActionResponse> list(
        @RequestParam(required = false) String symbol,
        @RequestParam(required = false) ActionType actionType,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate fromDate,
        @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate toDate,
        @RequestParam(defaultValue = "100") int limit,
        @RequestParam(defaultValue = "0") int offset
    ) {
        return caRepository.findFiltered(
                symbol != null ? symbol.toUpperCase() : null,
                actionType, fromDate, toDate,
                PageRequest.of(0, limit + offset))
            .stream().skip(offset).limit(limit)
            .map(CorporateActionResponse::from).toList();
    }
}
