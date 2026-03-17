package com.finlens.marketdata.repository;

import com.finlens.marketdata.model.OhlcvDaily;
import com.finlens.marketdata.model.OhlcvDailyId;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.util.List;

@Repository
public interface OhlcvDailyRepository extends JpaRepository<OhlcvDaily, OhlcvDailyId> {

    List<OhlcvDaily> findBySymbolAndTradeDateBetweenOrderByTradeDate(
        String symbol, LocalDate fromDate, LocalDate toDate);

    List<OhlcvDaily> findByTradeDateAndSeriesOrderBySymbol(LocalDate tradeDate, String series);

    List<OhlcvDaily> findByTradeDateOrderBySymbol(LocalDate tradeDate);

    @Modifying
    @Query(value = """
        INSERT INTO ohlcv_daily
            (symbol, trade_date, open, high, low, close, prev_close, volume,
             traded_value, series, isin, number_of_trades, deliverable_volume,
             delivery_pct, ingested_at)
        VALUES (:symbol, :tradeDate, :open, :high, :low, :close, :prevClose, :volume,
                :tradedValue, :series, :isin, :numberOfTrades, :deliverableVolume,
                :deliveryPct, now())
        ON CONFLICT (symbol, trade_date) DO UPDATE SET
            open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
            close = EXCLUDED.close, prev_close = EXCLUDED.prev_close,
            volume = EXCLUDED.volume, traded_value = EXCLUDED.traded_value,
            series = EXCLUDED.series, isin = EXCLUDED.isin,
            number_of_trades = EXCLUDED.number_of_trades,
            deliverable_volume = EXCLUDED.deliverable_volume,
            delivery_pct = EXCLUDED.delivery_pct,
            ingested_at = now()
        """, nativeQuery = true)
    void upsert(
        @Param("symbol") String symbol,
        @Param("tradeDate") LocalDate tradeDate,
        @Param("open") java.math.BigDecimal open,
        @Param("high") java.math.BigDecimal high,
        @Param("low") java.math.BigDecimal low,
        @Param("close") java.math.BigDecimal close,
        @Param("prevClose") java.math.BigDecimal prevClose,
        @Param("volume") long volume,
        @Param("tradedValue") java.math.BigDecimal tradedValue,
        @Param("series") String series,
        @Param("isin") String isin,
        @Param("numberOfTrades") Long numberOfTrades,
        @Param("deliverableVolume") Long deliverableVolume,
        @Param("deliveryPct") java.math.BigDecimal deliveryPct
    );
}
