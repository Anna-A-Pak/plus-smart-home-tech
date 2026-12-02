package ru.yandex.practicum.collector.service.handler.sensor;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.handler.SensorEventHandler;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

@RequiredArgsConstructor
public abstract class BaseSensorEventHandler<T extends SpecificRecord> implements SensorEventHandler {

    private final KafkaAvroEventProducer producer;

    public void handle(SensorEvent event) {
        SensorEventAvro sensorEventAvro = SensorEventAvro.newBuilder()
                .setId(event.getId())
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setPayload(fillPayload(event))
                .build();

        producer.sendMessageKafka("telemetry.sensors.v1", sensorEventAvro);
    }

    protected abstract T fillPayload(SensorEvent event);

}
