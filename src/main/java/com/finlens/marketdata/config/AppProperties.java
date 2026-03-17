package com.finlens.marketdata.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "app")
public record AppProperties(
    NseProperties nse,
    KafkaTopicProperties kafka,
    SchedulerProperties scheduler
) {
    public record NseProperties(
        @DefaultValue("https://www.nseindia.com") String baseUrl,
        @DefaultValue("https://www.nseindia.com/api") String apiBaseUrl,
        @DefaultValue("30") int requestTimeoutSeconds,
        @DefaultValue("3") int maxRetries,
        @DefaultValue("1.5") double retryBackoffSeconds,
        @DefaultValue("2.0") double rateLimitRps
    ) {}

    public record KafkaTopicProperties(
        @DefaultValue("market.nse.ohlcv") String ohlcvTopic,
        @DefaultValue("market.nse.symbol_master") String symbolTopic,
        @DefaultValue("market.nse.corporate_actions") String corporateActionsTopic
    ) {}

    public record SchedulerProperties(
        @DefaultValue("0 30 18 * * MON-FRI") String eodCron,
        @DefaultValue("0 0 8 * * MON-FRI") String symbolSyncCron,
        @DefaultValue("0 0 9 * * MON-FRI") String corporateActionsCron,
        @DefaultValue("Asia/Kolkata") String timezone
    ) {}
}
