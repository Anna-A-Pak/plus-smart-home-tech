package ru.yandex.practicum.analyzer.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.analyzer.handler.SnapshotHandler;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {

    private final Consumer<String, SensorsSnapshotAvro> consumer;
    private final AnalyzerKafkaProperties properties;
    private final SnapshotHandler snapshotHandler;

    public void start() {

        try {
            consumer.subscribe(List.of(properties.telemetry().snapshots()));

            while (true) {

                ConsumerRecords<String, SensorsSnapshotAvro> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {

                    snapshotHandler.handle(record.value());

                    TopicPartition partition = new TopicPartition(
                            record.topic(),
                            record.partition()
                    );

                    OffsetAndMetadata offset =
                            new OffsetAndMetadata(record.offset() + 1);

                    consumer.commitSync(Map.of(partition, offset));
                }
            }

        } catch (WakeupException ignored) {

        } catch (Exception e) {
            log.error("Ошибка во время обработки снапшотов", e);
        } finally {
            log.info("Закрываем консьюмер снапшотов");
            consumer.close();
        }
    }

    @PreDestroy
    private void stop() {
        consumer.wakeup();
    }
}
