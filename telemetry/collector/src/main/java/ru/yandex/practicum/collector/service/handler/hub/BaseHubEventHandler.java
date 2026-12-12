package ru.yandex.practicum.collector.service.handler.hub;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.collector.service.handler.HubEventHandler;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.time.Instant;

@RequiredArgsConstructor
public abstract class BaseHubEventHandler<T extends SpecificRecord> implements HubEventHandler {

    private final KafkaAvroEventProducer producer;
    private final KafkaEventProperties properties;

    @Override
    public void handle(HubEventProto event) {
        Timestamp timestamp = event.getTimestamp();
        Instant instant = Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());

        HubEventAvro hubEventAvro = HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(instant)
                .setPayload(fillPayload(event))
                .build();

        producer.sendMessageKafka(
                properties.telemetry().hubs(),
                event.getHubId(), instant,
                hubEventAvro
        );
    }

    public abstract T fillPayload(HubEventProto event);
}
