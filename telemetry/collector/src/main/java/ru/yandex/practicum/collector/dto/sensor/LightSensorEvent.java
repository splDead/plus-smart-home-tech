package ru.yandex.practicum.collector.dto.sensor;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString(callSuper = true)
public final class LightSensorEvent extends SensorEvent {

    private int linkQuality;

    private int luminosity;
}
