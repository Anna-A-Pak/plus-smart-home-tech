package ru.yandex.practicum.analyzer.handler.condition;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

@Component
public class TemperatureConditionHandler implements ConditionHandler {

    @Override
    public ConditionTypeAvro getType() {
        return ConditionTypeAvro.TEMPERATURE;
    }

    @Override
    public Integer getValue(Object data) {
        return switch (data) {
            case TemperatureSensorAvro sensor -> sensor.getTemperatureC();
            case ClimateSensorAvro sensor -> sensor.getTemperatureC();
            default -> null;
        };
    }
}
