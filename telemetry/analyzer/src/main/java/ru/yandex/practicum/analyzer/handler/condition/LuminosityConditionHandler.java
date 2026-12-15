package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;

@Component
public class LuminosityConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.LUMINOSITY;
    }

    @Override
    public Integer getValue(Object data) {
        if (data instanceof LightSensorAvro sensor) {
            return sensor.getLuminosity();
        }

        return null;
    }
}
