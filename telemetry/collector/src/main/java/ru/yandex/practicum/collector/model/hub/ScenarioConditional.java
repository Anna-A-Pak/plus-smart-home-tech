package ru.yandex.practicum.collector.model.hub;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class ScenarioConditional {
    private String sensorId;
    private ConditionType type;
    private ConditionalOperation operation;
    private Integer value;
}
