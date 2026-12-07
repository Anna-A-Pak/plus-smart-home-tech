package ru.yandex.practicum.collector.service.handler.hub;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.model.hub.*;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.List;

@Component(value = "SCENARIO_ADDED")
public class ScenarioAddedEventHandler extends BaseHubEventHandler<ScenarioAddedEventAvro> {

    public ScenarioAddedEventHandler(KafkaAvroEventProducer producer, KafkaEventProperties properties) {
        super(producer, properties);
    }

    @Override
    public HubEventType getType() {
        return HubEventType.SCENARIO_ADDED;
    }

    @Override
    public ScenarioAddedEventAvro fillPayload(HubEvent event) {
        ScenarioAddedEvent scenarioAddedEvent = (ScenarioAddedEvent) event;

        return ScenarioAddedEventAvro.newBuilder()
                .setName(scenarioAddedEvent.getName())
                .setConditions(getScenarioConditionAvroList(scenarioAddedEvent.getConditions()))
                .setActions(getDeviceActionAvroList(scenarioAddedEvent.getActions()))
                .build();

    }

    private List<ScenarioConditionAvro> getScenarioConditionAvroList(List<ScenarioConditional> list) {
        return list.stream()
                .map(scenarioConditional -> ScenarioConditionAvro.newBuilder()
                        .setSensorId(scenarioConditional.getSensorId())
                        .setType(ConditionTypeAvro.valueOf(scenarioConditional.getType().name()))
                        .setOperation(ConditionOperationAvro.valueOf(scenarioConditional.getOperation().name()))
                        .setValue(scenarioConditional.getValue())
                        .build()
                )
                .toList();
    }

    private List<DeviceActionAvro> getDeviceActionAvroList(List<DeviceAction> list) {
        return list.stream()
                .map(deviceAction -> DeviceActionAvro.newBuilder()
                        .setSensorId(deviceAction.getSensorId())
                        .setType(ActionTypeAvro.valueOf(deviceAction.getType().name()))
                        .setValue(deviceAction.getValue())
                        .build()
                )
                .toList();
    }
}
