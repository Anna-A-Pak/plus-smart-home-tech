package ru.yandex.practicum.analyzer.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Properties;

@Configuration
@EnableConfigurationProperties(AnalyzerKafkaProperties.class)
public class KafkaConsumerConfiguration {
    @Bean(destroyMethod = "")
    public Consumer<String, HubEventAvro> getHubConsumer(AnalyzerKafkaProperties properties) {

        Properties config = getConsumerProperties(
                properties.bootstrapServers(),
                properties.consumer().hub()
        );

        return new KafkaConsumer<>(config);
    }

    @Bean(destroyMethod = "")
    public Consumer<String, SensorsSnapshotAvro> getSnapshotConsumer(AnalyzerKafkaProperties properties) {

        Properties config = getConsumerProperties(
                properties.bootstrapServers(),
                properties.consumer().snapshot()
        );

        return new KafkaConsumer<>(config);
    }

    private Properties getConsumerProperties(
            String bootstrapServers,
            AnalyzerKafkaProperties.ConsumerSettings settings) {

        Properties config = new Properties();

        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, settings.groupId());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, settings.keyDeserializerClass());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, settings.valueDeserializerClass());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, settings.enableAutoCommit());

        return config;
    }
}
