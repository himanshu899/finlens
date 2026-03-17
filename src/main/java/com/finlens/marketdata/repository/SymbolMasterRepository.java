package com.finlens.marketdata.repository;

import com.finlens.marketdata.model.SymbolMaster;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface SymbolMasterRepository extends JpaRepository<SymbolMaster, String> {

    List<SymbolMaster> findByIsActiveTrueOrderBySymbol(Pageable pageable);

    List<SymbolMaster> findAllByOrderBySymbol(Pageable pageable);
}
