package ru.yandex.practicum.aggregator.service.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.util.Properties;

@Configuration
@EnableConfigurationProperties(AggregatorKafkaProperties.class)
public class KafkaConsumerConfiguration {

    @Bean(destroyMethod = "")
    public Consumer<String, SensorEventAvro> getConsumer(AggregatorKafkaProperties properties) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.consumer().groupId());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, properties.consumer().keyDeserializerClass());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, properties.consumer().valueDeserializerClass());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, properties.consumer().enableAutoCommit());


        return new KafkaConsumer<>(config);
    }
}
