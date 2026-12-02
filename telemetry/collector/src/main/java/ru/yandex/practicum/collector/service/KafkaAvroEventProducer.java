package ru.yandex.practicum.collector.service;

import jakarta.annotation.PreDestroy;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.service.serializer.EventAvroSerializer;

import java.util.Properties;

@Component
public class KafkaAvroEventProducer {
    private final Producer<String, SpecificRecordBase> producer;

    public KafkaAvroEventProducer() {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EventAvroSerializer.class);

        producer = new KafkaProducer<>(config);

    }

    public void sendMessageKafka(String topic, SpecificRecordBase event) {
        ProducerRecord<String, SpecificRecordBase> record = new ProducerRecord<>(topic, event);

        producer.send(record);
    }

    @PreDestroy
    private void close() {
        producer.close();
    }

}
