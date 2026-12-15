package ru.yandex.practicum.analyzer.handler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.service.ActionService;
import ru.yandex.practicum.analyzer.service.ConditionService;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class SnapshotHandler {

    private final ScenarioRepository scenarioRepository;
    private final ConditionService conditionService;
    private final ActionService actionService;

    public void handle(SensorsSnapshotAvro snapshot) {

        String hubId = snapshot.getHubId();

        List<Scenario> scenarios = scenarioRepository.findByHubId(hubId);

        log.debug("Получен снапшот хаба {}. Найдено сценариев: {}", hubId, scenarios.size());

        for (Scenario scenario : scenarios) {

            if (conditionService.checkConditions(scenario.getId(), snapshot)) {

                log.info("Выполнены условия сценария {} для хаба {}", scenario.getName(), hubId);

                actionService.executeActions(scenario);
            }
        }
    }
}
