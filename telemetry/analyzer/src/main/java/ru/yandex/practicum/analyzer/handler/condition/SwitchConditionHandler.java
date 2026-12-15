package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

@Component
public class SwitchConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.SWITCH;
    }

    @Override
    public Integer getValue(Object data) {
        if (data instanceof SwitchSensorAvro sensor) {
            return sensor.getState() ? 1 : 0;
        }

        return null;
    }
}
