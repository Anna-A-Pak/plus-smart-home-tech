package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ActionService {

    private final ActionRepository actionRepository;
    private final ScenarioActionRepository scenarioActionRepository;

    @GrpcClient("hub-router")
    private HubRouterControllerGrpc.HubRouterControllerBlockingStub hubRouterClient;

    public void executeActions(Scenario scenario) {

        List<ScenarioAction> scenarioActions = scenarioActionRepository.findByIdScenarioId(scenario.getId());

        List<Long> actionIds = scenarioActions.stream()
                .map(item -> item.getId().getActionId())
                .toList();

        Map<Long, Action> actions = actionRepository.findAllById(actionIds)
                .stream()
                .collect(Collectors.toMap(
                        Action::getId,
                        Function.identity()
                ));

        for (ScenarioAction scenarioAction : scenarioActions) {

            String sensorId = scenarioAction.getId().getSensorId();
            Long actionId = scenarioAction.getId().getActionId();

            Action action = actions.get(actionId);

            if (action == null) {
                log.warn("Действие с id {} для сценария {} не найдено", actionId, scenario.getName());
                continue;
            }

            DeviceActionRequest request = createRequest(scenario, sensorId, action);

            hubRouterClient.handleDeviceAction(request);

            log.info("Команда {} отправлена устройству {} в хабе {}", action.getType(), sensorId, scenario.getHubId());
        }
    }

    private DeviceActionRequest createRequest(
            Scenario scenario, String sensorId, Action action) {

        DeviceActionProto.Builder actionBuilder = DeviceActionProto.newBuilder()
                .setSensorId(sensorId)
                .setType(ActionTypeProto.valueOf(action.getType().name()));

        if (action.getValue() != null) {
            actionBuilder.setValue(action.getValue());
        }

        Instant now = Instant.now();

        Timestamp timestamp = Timestamp.newBuilder()
                .setSeconds(now.getEpochSecond())
                .setNanos(now.getNano())
                .build();

        return DeviceActionRequest.newBuilder()
                .setHubId(scenario.getHubId())
                .setScenarioName(scenario.getName())
                .setAction(actionBuilder.build())
                .setTimestamp(timestamp)
                .build();
    }
}
