package ru.yandex.practicum.collector.service.handler.sensor;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;

@Component(value = "CLIMATE_SENSOR")
public class ClimateSensorEventHandler extends BaseSensorEventHandler<ClimateSensorAvro> {

    public ClimateSensorEventHandler(KafkaAvroEventProducer producer, KafkaEventProperties properties) {
        super(producer, properties);
    }

    @Override
    public SensorEventProto.PayloadCase getType() {
        return SensorEventProto.PayloadCase.CLIMATE_SENSOR;
    }

    @Override
    public ClimateSensorAvro fillPayload(SensorEventProto event) {
        ClimateSensorProto climateSensorProto = event.getClimateSensor();
        return ClimateSensorAvro.newBuilder()
                .setHumidity(climateSensorProto.getHumidity())
                .setCo2Level(climateSensorProto.getCo2Level())
                .setTemperatureC(climateSensorProto.getTemperatureC())
                .build();

    }
}
