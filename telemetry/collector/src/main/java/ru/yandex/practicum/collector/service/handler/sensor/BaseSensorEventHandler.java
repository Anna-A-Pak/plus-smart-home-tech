package ru.yandex.practicum.collector.service.handler.sensor;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.collector.service.handler.SensorEventHandler;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;

@RequiredArgsConstructor
public abstract class BaseSensorEventHandler<T extends SpecificRecord> implements SensorEventHandler {

    private final KafkaAvroEventProducer producer;
    private final KafkaEventProperties properties;

    @Override
    public void handle(SensorEventProto event) {
        Timestamp timestamp = event.getTimestamp();
        Instant instant = Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());

        SensorEventAvro sensorEventAvro = SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(instant)
                .setPayload(fillPayload(event))
                .build();

        producer.sendMessageKafka(
                properties.telemetry().sensors(),
                event.getHubId(),
                instant,
                sensorEventAvro
        );

    }

    protected abstract T fillPayload(SensorEventProto event);

}
