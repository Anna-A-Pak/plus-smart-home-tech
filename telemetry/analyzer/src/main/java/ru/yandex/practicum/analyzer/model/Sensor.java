package ru.yandex.practicum.analyzer.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@Entity
@Table(name = "sensors")
public class Sensor {
    @Id
    @Column(name = "id", nullable = false)
    private String id;
    @Column(name = "hub_id")
    private String hubId;
}
