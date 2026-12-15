package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.SensorRepository;

import java.util.Objects;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class SensorService {

    private final SensorRepository sensorRepository;
    private final ScenarioService scenarioService;

    public void addDevice(String id, String hubId) {
        Optional<Sensor> foundSensor = sensorRepository.findById(id);

        if (foundSensor.isPresent()) {

            String storedHubId = foundSensor.get().getHubId();
            if (!Objects.equals(storedHubId, hubId)) {
                log.warn("Добавление датчика {} пропущено. Хаб в базе {}, хаб в событии {}", id, storedHubId, hubId);
            }
        } else {
            Sensor sensor = new Sensor();
            sensor.setId(id);
            sensor.setHubId(hubId);

            sensorRepository.save(sensor);
        }

    }

    @Transactional
    public void removeDevice(String id, String hubId) {
        Optional<Sensor> foundSensor = sensorRepository.findById(id);
        if (foundSensor.isEmpty()) {
            log.debug("Датчик {} не найден", id);
            return;
        }

        Sensor sensor = foundSensor.get();
        String storedHubId = sensor.getHubId();

        if (!Objects.equals(storedHubId, hubId)) {
            log.warn("Удаление датчика {} пропущено. Хаб в базе {}, хаб в событии {}", id, storedHubId, hubId);
            return;
        }

        scenarioService.removeScenariosBySensorId(id);
        sensorRepository.delete(sensor);
    }
}
