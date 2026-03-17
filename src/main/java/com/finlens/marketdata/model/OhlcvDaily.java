package com.finlens.marketdata.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.OffsetDateTime;

@Entity
@Table(name = "ohlcv_daily",
    indexes = {
        @Index(name = "ix_ohlcv_daily_trade_date", columnList = "trade_date"),
        @Index(name = "ix_ohlcv_daily_isin",       columnList = "isin")
    }
)
@IdClass(OhlcvDailyId.class)
@Getter @Setter
@NoArgsConstructor @AllArgsConstructor
@Builder
public class OhlcvDaily {

    @Id
    @Column(name = "symbol", length = 20, nullable = false)
    private String symbol;

    @Id
    @Column(name = "trade_date", nullable = false)
    private LocalDate tradeDate;

    @Column(name = "open", precision = 18, scale = 4, nullable = false)
    private BigDecimal open;

    @Column(name = "high", precision = 18, scale = 4, nullable = false)
    private BigDecimal high;

    @Column(name = "low", precision = 18, scale = 4, nullable = false)
    private BigDecimal low;

    @Column(name = "close", precision = 18, scale = 4, nullable = false)
    private BigDecimal close;

    @Column(name = "prev_close", precision = 18, scale = 4)
    private BigDecimal prevClose;

    @Column(name = "volume", nullable = false)
    private Long volume;

    @Column(name = "traded_value", precision = 24, scale = 4)
    private BigDecimal tradedValue;

    @Column(name = "series", length = 10)
    private String series;

    @Column(name = "isin", length = 12)
    private String isin;

    @Column(name = "number_of_trades")
    private Long numberOfTrades;

    @Column(name = "deliverable_volume")
    private Long deliverableVolume;

    @Column(name = "delivery_pct", precision = 6, scale = 2)
    private BigDecimal deliveryPct;

    @Column(name = "ingested_at", nullable = false, updatable = false,
            columnDefinition = "TIMESTAMPTZ DEFAULT now()")
    private OffsetDateTime ingestedAt;

    @PrePersist
    void prePersist() {
        if (ingestedAt == null) ingestedAt = OffsetDateTime.now();
    }
}
