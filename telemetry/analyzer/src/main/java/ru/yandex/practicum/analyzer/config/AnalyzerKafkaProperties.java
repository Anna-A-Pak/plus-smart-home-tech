package ru.yandex.practicum.analyzer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafka")
public record AnalyzerKafkaProperties(
        String bootstrapServers,
        Consumer consumer,
        Telemetry telemetry
) {
    public record Telemetry(
            String hubs,
            String snapshots
    ) {}

    public record Consumer(
            ConsumerSettings hub,
            ConsumerSettings snapshot
    ) {}

    public record ConsumerSettings(
            String groupId,
            String keyDeserializerClass,
            String valueDeserializerClass,
            Boolean enableAutoCommit
    ) {}
}
