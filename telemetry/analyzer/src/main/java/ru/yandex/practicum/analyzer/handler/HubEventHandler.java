package ru.yandex.practicum.analyzer.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.analyzer.service.SensorService;
import ru.yandex.practicum.kafka.telemetry.event.*;

@Service
@RequiredArgsConstructor
public class HubEventHandler {

    private final SensorService sensorService;
    private final ScenarioService scenarioService;

    public void handle(HubEventAvro event) {
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> sensorService.addDevice(added.getId(), event.getHubId());

            case DeviceRemovedEventAvro removed -> sensorService.removeDevice(removed.getId(), event.getHubId());

            case ScenarioAddedEventAvro added -> scenarioService.addScenario(added, event.getHubId());

            case ScenarioRemovedEventAvro removed -> scenarioService.removeScenario(removed.getName(), event.getHubId());

            default -> throw new IllegalArgumentException("Неподдерживаемое событие хаба");
        }
    }

}
