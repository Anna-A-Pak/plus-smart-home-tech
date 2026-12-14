package ru.yandex.practicum.aggregator.service.config;


import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafka")
public record AggregatorKafkaProperties(
        String bootstrapServers,
        Consumer consumer,
        Producer producer,
        Telemetry telemetry
) {
    public record Consumer(
            String groupId,
            String keyDeserializerClass,
            String valueDeserializerClass,
            Boolean enableAutoCommit
    ){}

    public record Producer(
            String keySerializerClass,
            String valueSerializerClass
    ){}

    public record Telemetry(
            String sensors,
            String snapshots
    ) {}
}
