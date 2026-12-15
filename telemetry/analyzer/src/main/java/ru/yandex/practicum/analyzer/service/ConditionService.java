package ru.yandex.practicum.analyzer.service;

import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.handler.condition.ConditionHandler;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public class ConditionService {

    private final ConditionRepository conditionRepository;
    private final ScenarioConditionRepository scenarioConditionRepository;
    private final Map<ConditionTypeAvro, ConditionHandler> handlers;

    public ConditionService(
            ConditionRepository conditionRepository,
            ScenarioConditionRepository scenarioConditionRepository,
            List<ConditionHandler> handlers) {

        this.conditionRepository = conditionRepository;
        this.scenarioConditionRepository = scenarioConditionRepository;

        this.handlers = handlers.stream()
                .collect(Collectors.toMap(
                        ConditionHandler::getType,
                        Function.identity()
                ));
    }

    public boolean checkConditions(Long scenarioId, SensorsSnapshotAvro snapshot) {

        List<ScenarioCondition> scenarioConditions = scenarioConditionRepository.findByIdScenarioId(scenarioId);

        if (scenarioConditions.isEmpty()) {
            return false;
        }

        List<Long> conditionIds = scenarioConditions.stream()
                .map(item -> item.getId().getConditionId())
                .toList();

        Map<Long, Condition> conditions = conditionRepository.findAllById(conditionIds)
                .stream()
                .collect(Collectors.toMap(
                        Condition::getId,
                        Function.identity()
                ));

        for (ScenarioCondition scenarioCondition : scenarioConditions) {

            String sensorId = scenarioCondition.getId().getSensorId();
            Long conditionId = scenarioCondition.getId().getConditionId();

            SensorStateAvro state = snapshot.getSensorsState().get(sensorId);
            Condition condition = conditions.get(conditionId);

            if (state == null || state.getData() == null || condition == null) {
                return false;
            }

            if (!checkCondition(condition, state)) {
                return false;
            }
        }

        return true;
    }

    private boolean checkCondition(Condition condition, SensorStateAvro state) {

        ConditionHandler handler = handlers.get(condition.getType());

        if (handler == null || condition.getOperation() == null) {
            return false;
        }

        Integer actualValue = handler.getValue(state.getData());
        Integer expectedValue = condition.getValue();

        if (actualValue == null || expectedValue == null) {
            return false;
        }

        return switch (condition.getOperation()) {
            case EQUALS -> actualValue.equals(expectedValue);
            case GREATER_THAN -> actualValue > expectedValue;
            case LOWER_THAN -> actualValue < expectedValue;
        };
    }
}
