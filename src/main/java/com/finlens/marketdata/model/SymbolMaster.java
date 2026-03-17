package com.finlens.marketdata.model;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UpdateTimestamp;

import java.time.LocalDate;
import java.time.OffsetDateTime;

@Entity
@Table(name = "symbol_master",
    indexes = {
        @Index(name = "ix_symbol_master_isin",         columnList = "isin"),
        @Index(name = "ix_symbol_master_company_name", columnList = "company_name")
    }
)
@Getter @Setter
@NoArgsConstructor @AllArgsConstructor
@Builder
public class SymbolMaster {

    @Id
    @Column(name = "symbol", length = 20)
    private String symbol;

    @Column(name = "isin", length = 12)
    private String isin;

    @Column(name = "company_name", length = 200)
    private String companyName;

    @Column(name = "series", length = 10)
    private String series;

    @Column(name = "industry", length = 100)
    private String industry;

    @Column(name = "macro_sector", length = 100)
    private String macroSector;

    @Column(name = "sector", length = 100)
    private String sector;

    @Column(name = "basic_industry", length = 100)
    private String basicIndustry;

    @Column(name = "date_of_listing")
    private LocalDate dateOfListing;

    @Column(name = "is_active", nullable = false)
    @Builder.Default
    private boolean isActive = true;

    @Column(name = "delisting_date")
    private LocalDate delistingDate;

    @Column(name = "in_nifty50", nullable = false)
    @Builder.Default
    private boolean inNifty50 = false;

    @Column(name = "in_nifty100", nullable = false)
    @Builder.Default
    private boolean inNifty100 = false;

    @Column(name = "in_nifty500", nullable = false)
    @Builder.Default
    private boolean inNifty500 = false;

    @Column(name = "created_at", nullable = false, updatable = false,
            columnDefinition = "TIMESTAMPTZ DEFAULT now()")
    private OffsetDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false,
            columnDefinition = "TIMESTAMPTZ DEFAULT now()")
    private OffsetDateTime updatedAt;

    @PrePersist
    void prePersist() {
        if (createdAt == null) createdAt = OffsetDateTime.now();
        if (updatedAt == null) updatedAt = OffsetDateTime.now();
    }
}
