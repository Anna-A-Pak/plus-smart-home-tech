package ru.yandex.practicum.collector;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import ru.yandex.practicum.collector.controller.EventController;
import ru.yandex.practicum.collector.model.hub.DeviceAddedEvent;
import ru.yandex.practicum.collector.model.hub.HubEvent;
import ru.yandex.practicum.collector.model.hub.HubEventType;
import ru.yandex.practicum.collector.model.hub.DeviceType;
import ru.yandex.practicum.collector.model.sensor.LightSensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEvent;
import ru.yandex.practicum.collector.model.sensor.SensorEventType;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@WebMvcTest(EventController.class)
public class TestEventController {

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    public void testLightSensorEvent() throws Exception {

        String json = "{\"id\":\"sensor.light.3\"," +
                "\"hubId\":\"hub-2\"," +
                "\"timestamp\":\"2024-08-06T16:54:03.129Z\"," +
                "\"type\":\"LIGHT_SENSOR_EVENT\"," +
                "\"linkQuality\":75," +
                "\"luminosity\":59}";

        SensorEvent event = objectMapper.readValue(json, SensorEvent.class);

        LightSensorEvent sensorEvent = assertInstanceOf(LightSensorEvent.class, event);
        assertAll(
                () -> assertEquals("sensor.light.3", sensorEvent.getId()),
                () -> assertEquals("hub-2", sensorEvent.getHubId()),
                () -> assertEquals(Instant.parse("2024-08-06T16:54:03.129Z"), sensorEvent.getTimestamp()),
                () -> assertEquals(SensorEventType.LIGHT_SENSOR_EVENT, sensorEvent.getType()),
                () -> assertEquals(75, sensorEvent.getLinkQuality()),
                () -> assertEquals(59, sensorEvent.getLuminosity())
        );

    }

    @Test
    public void testDeviceAddedEvent() throws Exception {

        String json = "{\"hubId\":\"hub.12345\"," +
                "\"timestamp\":\"2024-08-06T15:11:24.157Z\"," +
                "\"type\":\"DEVICE_ADDED\"," +
                "\"id\":\"sensor.light.3\"," +
                "\"deviceType\":\"MOTION_SENSOR\"}";

        HubEvent hubEvent = objectMapper.readValue(json, HubEvent.class);

        DeviceAddedEvent event = assertInstanceOf(DeviceAddedEvent.class, hubEvent);
        assertAll(
                () -> assertEquals("hub.12345", event.getHubId()),
                () -> assertEquals(Instant.parse("2024-08-06T15:11:24.157Z"), event.getTimestamp()),
                () -> assertEquals(HubEventType.DEVICE_ADDED, event.getType()),
                () -> assertEquals("sensor.light.3", event.getId()),
                () -> assertEquals(DeviceType.MOTION_SENSOR, event.getDeviceType())
        );
    }
}
