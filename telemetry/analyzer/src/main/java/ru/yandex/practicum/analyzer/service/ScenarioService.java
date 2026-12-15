package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.*;
import ru.yandex.practicum.analyzer.repository.*;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScenarioService {

    private final ScenarioRepository scenarioRepository;
    private final SensorRepository sensorRepository;
    private final ConditionRepository conditionRepository;
    private final ActionRepository actionRepository;
    private final ScenarioConditionRepository scenarioConditionRepository;
    private final ScenarioActionRepository scenarioActionRepository;

    @Transactional
    public void addScenario(ScenarioAddedEventAvro event, String hubId) {

        if (!checkSensors(event, hubId)) {
            return;
        }

        Optional<Scenario> foundScenario = scenarioRepository.findByHubIdAndName(hubId, event.getName());

        Scenario scenario;

        if (foundScenario.isPresent()) {
            scenario = foundScenario.get();

            removeConditions(scenario.getId());
            removeActions(scenario.getId());

        } else {
            scenario = new Scenario();
            scenario.setHubId(hubId);
            scenario.setName(event.getName());

            scenario = scenarioRepository.save(scenario);
        }

        for (ScenarioConditionAvro condition : event.getConditions()) {
            saveCondition(condition, scenario.getId());
        }

        for (DeviceActionAvro action : event.getActions()) {
            saveAction(action, scenario.getId());
        }
    }

    @Transactional
    public void removeScenario(String name, String hubId) {

        Optional<Scenario> foundScenario = scenarioRepository
                .findByHubIdAndName(hubId, name);

        if (foundScenario.isEmpty()) {
            log.debug("Сценарий {} не найден в хабе {}", name, hubId);
            return;
        }

        Scenario scenario = foundScenario.get();

        removeConditions(scenario.getId());
        removeActions(scenario.getId());

        scenarioRepository.delete(scenario);
    }

    @Transactional
    public void removeScenariosBySensorId(String sensorId) {

        Set<Long> scenarioIds = new HashSet<>();

        List<ScenarioCondition> conditions = scenarioConditionRepository
                .findByIdSensorId(sensorId);

        for (ScenarioCondition condition : conditions) {
            scenarioIds.add(condition.getId().getScenarioId());
        }

        List<ScenarioAction> actions = scenarioActionRepository
                .findByIdSensorId(sensorId);

        for (ScenarioAction action : actions) {
            scenarioIds.add(action.getId().getScenarioId());
        }

        for (Long scenarioId : scenarioIds) {
            removeConditions(scenarioId);
            removeActions(scenarioId);

            scenarioRepository.deleteById(scenarioId);
        }
    }

    private boolean checkSensors(ScenarioAddedEventAvro event, String hubId) {

        for (ScenarioConditionAvro condition : event.getConditions()) {
            if (sensorRepository.findByIdAndHubId(condition.getSensorId(), hubId).isEmpty()) {

                log.warn("Датчик {} не найден в хабе {}. Добавление сценария {} пропущено",
                        condition.getSensorId(),
                        hubId,
                        event.getName());

                return false;
            }
        }

        for (DeviceActionAvro action : event.getActions()) {
            if (sensorRepository.findByIdAndHubId(action.getSensorId(), hubId).isEmpty()) {

                log.warn("Устройство {} не найдено в хабе {}. Добавление сценария {} пропущено",
                        action.getSensorId(),
                        hubId,
                        event.getName());

                return false;
            }
        }

        return true;
    }

    private void saveCondition(ScenarioConditionAvro event, Long scenarioId) {

        Condition condition = new Condition();
        condition.setType(event.getType());
        condition.setOperation(event.getOperation());
        condition.setValue(getConditionValue(event.getValue()));

        condition = conditionRepository.save(condition);

        ScenarioConditionId id = new ScenarioConditionId();
        id.setScenarioId(scenarioId);
        id.setSensorId(event.getSensorId());
        id.setConditionId(condition.getId());

        ScenarioCondition scenarioCondition = new ScenarioCondition();
        scenarioCondition.setId(id);

        scenarioConditionRepository.save(scenarioCondition);
    }

    private void saveAction(DeviceActionAvro event, Long scenarioId) {

        Action action = new Action();
        action.setType(event.getType());
        action.setValue(event.getValue());

        action = actionRepository.save(action);

        ScenarioActionId id = new ScenarioActionId();
        id.setScenarioId(scenarioId);
        id.setSensorId(event.getSensorId());
        id.setActionId(action.getId());

        ScenarioAction scenarioAction = new ScenarioAction();
        scenarioAction.setId(id);

        scenarioActionRepository.save(scenarioAction);
    }

    private Integer getConditionValue(Object value) {

        if (value instanceof Boolean booleanValue) {
            return booleanValue ? 1 : 0;
        }

        return (Integer) value;
    }

    private void removeConditions(Long scenarioId) {

        List<ScenarioCondition> conditions = scenarioConditionRepository.findByIdScenarioId(scenarioId);

        scenarioConditionRepository.deleteAll(conditions);
        scenarioConditionRepository.flush();

        for (ScenarioCondition condition : conditions) {
            conditionRepository.deleteById(condition.getId().getConditionId());
        }
    }

    private void removeActions(Long scenarioId) {

        List<ScenarioAction> actions = scenarioActionRepository.findByIdScenarioId(scenarioId);

        scenarioActionRepository.deleteAll(actions);
        scenarioActionRepository.flush();

        for (ScenarioAction action : actions) {
            actionRepository.deleteById(action.getId().getActionId());
        }
    }
}
