package com.finlens.marketdata.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finlens.marketdata.config.AppProperties;
import com.finlens.marketdata.kafka.event.CorporateActionEvent;
import com.finlens.marketdata.model.CorporateAction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Slf4j
@RequiredArgsConstructor
public class CorporateActionsProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AppProperties appProperties;
    private final ObjectMapper objectMapper;

    public int publishBatch(List<CorporateAction> records) {
        String topic = appProperties.kafka().corporateActionsTopic();
        int count = 0;
        for (CorporateAction ca : records) {
            try {
                CorporateActionEvent event = CorporateActionEvent.from(ca);
                String json = objectMapper.writeValueAsString(event);
                kafkaTemplate.send(topic, ca.getSymbol(), json);
                count++;
            } catch (Exception e) {
                log.warn("Failed to publish CorporateActionEvent for {}: {}", ca.getSymbol(), e.getMessage());
            }
        }
        return count;
    }
}
