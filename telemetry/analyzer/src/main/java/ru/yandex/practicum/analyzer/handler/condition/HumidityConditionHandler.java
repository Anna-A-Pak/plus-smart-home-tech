package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;

@Component
public class HumidityConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.HUMIDITY;
    }

    @Override
    public Integer getValue(Object data) {
        if (data instanceof ClimateSensorAvro sensor) {
            return sensor.getHumidity();
        }

        return null;
    }
}
