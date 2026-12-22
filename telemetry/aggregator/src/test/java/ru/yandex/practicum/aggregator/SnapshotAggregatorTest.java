package ru.yandex.practicum.aggregator;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.deserializer.BaseAvroDeserializer;
import ru.yandex.practicum.kafka.serializer.AvroSerializer;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotAggregatorTest {

    private final SnapshotAggregator aggregator = new SnapshotAggregator();

    @Test
    void updatesSnapshotOnlyWhenStateChanges() {
        assertThat(aggregator.updateState(event("hub1", "s1", 100, 10))).isPresent();
        assertThat(aggregator.updateState(event("hub1", "s1", 100, 10))).as("duplicate").isEmpty();
        assertThat(aggregator.updateState(event("hub1", "s1", 200, 10))).as("same data").isEmpty();
        assertThat(aggregator.updateState(event("hub1", "s1", 50, 99))).as("outdated").isEmpty();
        assertThat(aggregator.updateState(event("hub2", "s1", 100, 10)).orElseThrow().getSensorsState())
                .as("hubs are isolated").hasSize(1);

        aggregator.updateState(event("hub1", "s2", 250, 5));
        SensorsSnapshotAvro snapshot = aggregator.updateState(event("hub1", "s1", 300, 20)).orElseThrow();

        assertThat(snapshot.getTimestamp()).isEqualTo(Instant.ofEpochMilli(300));
        assertThat(snapshot.getSensorsState()).containsOnlyKeys("s1", "s2");
        assertThat(snapshot.getSensorsState().get("s1").getData()).isEqualTo(new LightSensorAvro(1, 20));

        byte[] bytes = new AvroSerializer().serialize("topic", snapshot);
        try (var deserializer = new BaseAvroDeserializer<SensorsSnapshotAvro>(SensorsSnapshotAvro.getClassSchema())) {
            assertThat(deserializer.deserialize("topic", bytes)).isEqualTo(snapshot);
        }
    }

    private static SensorEventAvro event(String hubId, String id, long timestamp, int luminosity) {
        return new SensorEventAvro(id, hubId, Instant.ofEpochMilli(timestamp), new LightSensorAvro(1, luminosity));
    }
}
