package ru.yandex.practicum.aggregator.service;

import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

@Service
public class SnapshotAggregator {
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    public Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        SensorsSnapshotAvro snapshot;
        SensorStateAvro state = new SensorStateAvro();

        if (snapshots.containsKey(event.getHubId())) {

            snapshot = snapshots.get(event.getHubId());

            if (snapshot.getSensorsState().containsKey(event.getId())) {
                SensorStateAvro oldState = snapshot.getSensorsState().get(event.getId());

                if (Objects.equals(oldState.getData(), event.getPayload())) {
                    if (oldState.getTimestamp().isBefore(event.getTimestamp())) {
                        oldState.setTimestamp(event.getTimestamp());
                    }
                    return Optional.empty();
                }

                if (!Objects.equals(oldState.getData(), event.getPayload())
                        && oldState.getTimestamp().isAfter(event.getTimestamp())) {
                    return Optional.empty();
                }
            }

        } else {
            snapshot = new SensorsSnapshotAvro();
            snapshot.setSensorsState(new HashMap<>());
        }

        state.setData(event.getPayload());
        state.setTimestamp(event.getTimestamp());

        snapshot.setHubId(event.getHubId());
        snapshot.setTimestamp(event.getTimestamp());
        snapshot.getSensorsState().put(event.getId(), state);
        snapshots.put(event.getHubId(), snapshot);

        return Optional.of(snapshot);

    }

}
