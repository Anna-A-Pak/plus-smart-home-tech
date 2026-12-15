package ru.yandex.practicum.analyzer.handler.condition;

import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;

public interface ConditionHandler {

    ConditionTypeAvro getType();

    Integer getValue(Object data);
}
