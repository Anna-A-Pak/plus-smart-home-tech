package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;

@Component
public class Co2LevelConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.CO2LEVEL;
    }

    @Override
    public Integer getValue(Object data) {
        if (data instanceof ClimateSensorAvro sensor) {
            return sensor.getCo2Level();
        }

        return null;
    }
}
