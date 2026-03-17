package com.finlens.marketdata.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finlens.marketdata.config.AppProperties;
import com.finlens.marketdata.kafka.event.SymbolMasterEvent;
import com.finlens.marketdata.model.SymbolMaster;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Slf4j
@RequiredArgsConstructor
public class SymbolProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AppProperties appProperties;
    private final ObjectMapper objectMapper;

    public int publishBatch(List<SymbolMaster> records) {
        String topic = appProperties.kafka().symbolTopic();
        int count = 0;
        for (SymbolMaster sm : records) {
            try {
                SymbolMasterEvent event = SymbolMasterEvent.from(sm);
                String json = objectMapper.writeValueAsString(event);
                kafkaTemplate.send(topic, sm.getSymbol(), json);
                count++;
            } catch (Exception e) {
                log.warn("Failed to publish SymbolMasterEvent for {}: {}", sm.getSymbol(), e.getMessage());
            }
        }
        return count;
    }
}
