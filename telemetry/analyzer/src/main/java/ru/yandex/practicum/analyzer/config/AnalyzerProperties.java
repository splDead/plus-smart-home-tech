package ru.yandex.practicum.analyzer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@ConfigurationProperties("analyzer")
public record AnalyzerProperties(Duration hubRouterTimeout, Kafka kafka) {

    public record Kafka(String bootstrapServers, Consumer hubs, Consumer snapshots) {
    }

    public record Consumer(String topic, Duration pollTimeout, Map<String, String> properties) {
    }
}
