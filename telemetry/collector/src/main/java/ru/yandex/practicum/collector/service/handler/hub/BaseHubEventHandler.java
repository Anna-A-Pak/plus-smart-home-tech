package ru.yandex.practicum.collector.service.handler.hub;

import lombok.RequiredArgsConstructor;
import org.apache.avro.specific.SpecificRecord;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.collector.service.handler.HubEventHandler;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

@RequiredArgsConstructor
public abstract class BaseHubEventHandler<T extends SpecificRecord> implements HubEventHandler {

    private final KafkaAvroEventProducer producer;
    private final KafkaEventProperties properties;

    @Override
    public void handle(HubEvent event) {
        HubEventAvro hubEventAvro = HubEventAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setPayload(fillPayload(event))
                .build();

        producer.sendMessageKafka(properties.telemetry().hubs(), event.getHubId(), event.getTimestamp(), hubEventAvro);
    }

    public abstract T fillPayload(HubEvent event);
}
