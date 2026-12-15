package ru.yandex.practicum.collector.service.handler.sensor;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.collector.service.KafkaAvroEventProducer;
import ru.yandex.practicum.collector.service.KafkaEventProperties;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;

@Component(value = "MOTION_SENSOR")
public class MotionSensorEventHandler extends BaseSensorEventHandler<MotionSensorAvro> {

    public MotionSensorEventHandler(KafkaAvroEventProducer producer, KafkaEventProperties properties) {
        super(producer, properties);
    }

    @Override
    public SensorEventProto.PayloadCase getType() {
        return SensorEventProto.PayloadCase.MOTION_SENSOR;
    }

    @Override
    public MotionSensorAvro fillPayload(SensorEventProto event) {
        MotionSensorProto motionSensorProto = event.getMotionSensor();

        return MotionSensorAvro.newBuilder()
                .setMotion(motionSensorProto.getMotion())
                .setLinkQuality(motionSensorProto.getLinkQuality())
                .setVoltage(motionSensorProto.getVoltage())
                .build();

    }
}
