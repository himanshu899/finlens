package com.finlens.marketdata.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.OffsetDateTime;

@Entity
@Table(name = "corporate_actions",
    uniqueConstraints = @UniqueConstraint(
        name = "uq_corporate_actions_symbol_type_exdate",
        columnNames = {"symbol", "action_type", "ex_date"}
    ),
    indexes = {
        @Index(name = "ix_corporate_actions_symbol",  columnList = "symbol"),
        @Index(name = "ix_corporate_actions_ex_date", columnList = "ex_date"),
        @Index(name = "ix_corporate_actions_isin",    columnList = "isin")
    }
)
@Getter @Setter
@NoArgsConstructor @AllArgsConstructor
@Builder
public class CorporateAction {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "symbol", length = 20, nullable = false)
    private String symbol;

    @Column(name = "isin", length = 12)
    private String isin;

    @Column(name = "series", length = 10)
    private String series;

    @Enumerated(EnumType.STRING)
    @Column(name = "action_type", nullable = false,
            columnDefinition = "corporate_action_type")
    private ActionType actionType;

    @Column(name = "ex_date", nullable = false)
    private LocalDate exDate;

    @Column(name = "record_date")
    private LocalDate recordDate;

    @Column(name = "payment_date")
    private LocalDate paymentDate;

    @Column(name = "ratio_numerator", precision = 18, scale = 6)
    private BigDecimal ratioNumerator;

    @Column(name = "ratio_denominator", precision = 18, scale = 6)
    private BigDecimal ratioDenominator;

    @Column(name = "dividend_amount", precision = 18, scale = 4)
    private BigDecimal dividendAmount;

    @Column(name = "remarks", columnDefinition = "TEXT")
    private String remarks;

    @Column(name = "ingested_at", nullable = false, updatable = false,
            columnDefinition = "TIMESTAMPTZ DEFAULT now()")
    private OffsetDateTime ingestedAt;

    @PrePersist
    void prePersist() {
        if (ingestedAt == null) ingestedAt = OffsetDateTime.now();
    }
}
