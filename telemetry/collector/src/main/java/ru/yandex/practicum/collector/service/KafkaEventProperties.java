package ru.yandex.practicum.collector.service;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafka")
public record KafkaEventProperties(
        Telemetry telemetry,
        String bootstrapServers,
        String keySerializerClass,
        String valueSerializerClass
) {
    public record Telemetry(
            String sensors,
            String hubs
    ) {}
}
