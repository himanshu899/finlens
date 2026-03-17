package com.finlens.marketdata.repository;

import com.finlens.marketdata.model.ActionType;
import com.finlens.marketdata.model.CorporateAction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

@Repository
public interface CorporateActionRepository extends JpaRepository<CorporateAction, Long> {

    Optional<CorporateAction> findBySymbolAndActionTypeAndExDate(
        String symbol, ActionType actionType, LocalDate exDate);

    @Query("""
        SELECT ca FROM CorporateAction ca
        WHERE (:symbol IS NULL OR ca.symbol = :symbol)
          AND (:actionType IS NULL OR ca.actionType = :actionType)
          AND (:fromDate IS NULL OR ca.exDate >= :fromDate)
          AND (:toDate   IS NULL OR ca.exDate <= :toDate)
        ORDER BY ca.exDate DESC
        """)
    List<CorporateAction> findFiltered(
        @Param("symbol")     String symbol,
        @Param("actionType") ActionType actionType,
        @Param("fromDate")   LocalDate fromDate,
        @Param("toDate")     LocalDate toDate,
        org.springframework.data.domain.Pageable pageable
    );
}
