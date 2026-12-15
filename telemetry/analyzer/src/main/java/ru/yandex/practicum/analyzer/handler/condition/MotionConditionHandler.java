package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;

@Component
public class MotionConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.MOTION;
    }

    @Override
    public Integer getValue(Object data) {
        if (data instanceof MotionSensorAvro sensor) {
            return sensor.getMotion() ? 1 : 0;
        }

        return null;
    }
}
