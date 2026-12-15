package ru.yandex.practicum.collector.service.handler.hub;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.kafka.telemetry.event.*;

import java.util.List;

@Component(value = "SCENARIO_ADDED")
public class ScenarioAddedEventHandler extends BaseHubEventHandler<ScenarioAddedEventAvro> {

    public ScenarioAddedEventHandler(KafkaAvroEventProducer producer, KafkaEventProperties properties) {
        super(producer, properties);
    }

    @Override
    public HubEventProto.PayloadCase getType() {
        return HubEventProto.PayloadCase.SCENARIO_ADDED;
    }

    @Override
    public ScenarioAddedEventAvro fillPayload(HubEventProto event) {
        ScenarioAddedEventProto scenarioAddedEventProto = event.getScenarioAdded();

        return ScenarioAddedEventAvro.newBuilder()
                .setName(scenarioAddedEventProto.getName())
                .setConditions(getScenarioConditionAvroList(scenarioAddedEventProto.getConditionList()))
                .setActions(getDeviceActionAvroList(scenarioAddedEventProto.getActionList()))
                .build();

    }

    private List<ScenarioConditionAvro> getScenarioConditionAvroList(List<ScenarioConditionProto> list) {
        return list.stream()
                .map(scenarioConditional -> ScenarioConditionAvro.newBuilder()
                        .setSensorId(scenarioConditional.getSensorId())
                        .setType(ConditionTypeAvro.valueOf(scenarioConditional.getType().name()))
                        .setOperation(ConditionOperationAvro.valueOf(scenarioConditional.getOperation().name()))
                        .setValue(
                                switch (scenarioConditional.getValueCase()) {
                                    case BOOL_VALUE -> scenarioConditional.getBoolValue();
                                    case INT_VALUE -> scenarioConditional.getIntValue();
                                    case VALUE_NOT_SET -> null;
                                }
                        )
                        .build()
                )
                .toList();
    }

    private List<DeviceActionAvro> getDeviceActionAvroList(List<DeviceActionProto> list) {
        return list.stream()
                .map(deviceAction -> DeviceActionAvro.newBuilder()
                        .setSensorId(deviceAction.getSensorId())
                        .setType(ActionTypeAvro.valueOf(deviceAction.getType().name()))
                        .setValue(deviceAction.hasValue() ? deviceAction.getValue() : null)
                        .build()
                )
                .toList();
    }

}
