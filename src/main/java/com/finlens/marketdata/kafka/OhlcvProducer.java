package com.finlens.marketdata.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finlens.marketdata.config.AppProperties;
import com.finlens.marketdata.kafka.event.OhlcvEvent;
import com.finlens.marketdata.model.OhlcvDaily;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Slf4j
@RequiredArgsConstructor
public class OhlcvProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AppProperties appProperties;
    private final ObjectMapper objectMapper;

    public int publishBatch(List<OhlcvDaily> records) {
        String topic = appProperties.kafka().ohlcvTopic();
        int count = 0;
        for (OhlcvDaily record : records) {
            try {
                OhlcvEvent event = OhlcvEvent.from(record);
                String json = objectMapper.writeValueAsString(event);
                kafkaTemplate.send(topic, record.getSymbol(), json);
                count++;
            } catch (Exception e) {
                log.warn("Failed to publish OhlcvEvent for {}: {}", record.getSymbol(), e.getMessage());
            }
        }
        return count;
    }
}
