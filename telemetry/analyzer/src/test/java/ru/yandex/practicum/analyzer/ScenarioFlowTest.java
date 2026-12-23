package ru.yandex.practicum.analyzer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.orm.jpa.TestEntityManager;
import org.springframework.context.annotation.Import;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.analyzer.service.HubEventService;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest(properties = {
        "spring.sql.init.mode=never",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.jpa.properties.hibernate.globally_quoted_identifiers=true"
})
@Import({HubEventService.class, ScenarioService.class})
class ScenarioFlowTest {

    private static final String HUB = "hub1";

    @Autowired
    private HubEventService hubEvents;
    @Autowired
    private ScenarioService scenarios;
    @Autowired
    private ScenarioRepository scenarioRepository;
    @Autowired
    private SensorRepository sensorRepository;
    @Autowired
    private ConditionRepository conditionRepository;
    @Autowired
    private ActionRepository actionRepository;
    @Autowired
    private TestEntityManager entityManager;

    @BeforeEach
    void addDevices() {
        for (String id : List.of("climate", "motion", "heater")) {
            handle(new DeviceAddedEventAvro(id, DeviceTypeAvro.SWITCH_SENSOR));
        }
        handle(scenario(15,
                condition("climate", ConditionTypeAvro.HUMIDITY, ConditionOperationAvro.GREATER_THAN, 30),
                condition("motion", ConditionTypeAvro.MOTION, ConditionOperationAvro.EQUALS, true)));
    }

    @Test
    void runsScenarioOnlyWhenAllConditionsAreMet() {
        List<DeviceActionRequest> actions = scenarios.findActions(snapshot(HUB, 14, 31, true));
        assertThat(actions).hasSize(1);
        assertThat(actions.getFirst().getScenarioName()).isEqualTo("heating");
        assertThat(actions.getFirst().getAction().getSensorId()).isEqualTo("heater");
        assertThat(actions.getFirst().getAction().hasValue()).isFalse();

        assertThat(scenarios.findActions(snapshot(HUB, 15, 31, true))).as("temperature").isEmpty();
        assertThat(scenarios.findActions(snapshot(HUB, 14, 30, true))).as("humidity").isEmpty();
        assertThat(scenarios.findActions(snapshot(HUB, 14, 31, false))).as("motion").isEmpty();
        assertThat(scenarios.findActions(snapshot("hub2", 14, 31, true))).as("other hub").isEmpty();
        assertThat(scenarios.findActions(new SensorsSnapshotAvro(HUB, Instant.now(), Map.of())))
                .as("no sensor data").isEmpty();
    }

    @Test
    void repeatedEventsUpdateScenarioWithoutLeftovers() {
        handle(new DeviceAddedEventAvro("climate", DeviceTypeAvro.CLIMATE_SENSOR));
        handle(scenario(20));

        assertThat(scenarioRepository.count()).isEqualTo(1);
        assertThat(conditionRepository.count()).isEqualTo(1);
        assertThat(actionRepository.count()).isEqualTo(1);
        assertThat(scenarios.findActions(snapshot(HUB, 19, 0, false))).hasSize(1);
    }

    @Test
    void ignoresScenarioWithUnknownSensor() {
        handle(scenario(20, condition("unknown", ConditionTypeAvro.SWITCH, ConditionOperationAvro.EQUALS, true)));

        assertThat(conditionRepository.count()).as("the old version stays").isEqualTo(3);
    }

    @Test
    void removesScenario() {
        handle(new ScenarioRemovedEventAvro("heating"));
        handle(new ScenarioRemovedEventAvro("heating"));

        assertThat(sensorRepository.count()).isEqualTo(3);
        assertNoScenarios();
    }

    @Test
    void removesSensorWithItsScenarios() {
        handle(new DeviceRemovedEventAvro("motion"));
        handle(new DeviceRemovedEventAvro("motion"));

        assertThat(sensorRepository.count()).isEqualTo(2);
        assertNoScenarios();
    }

    private void assertNoScenarios() {
        assertThat(scenarioRepository.count()).isZero();
        assertThat(conditionRepository.count()).isZero();
        assertThat(actionRepository.count()).isZero();
    }

    private void handle(Object payload) {
        hubEvents.handle(new HubEventAvro(HUB, Instant.now(), payload));
        entityManager.flush();
        entityManager.clear();
    }

    private static ScenarioAddedEventAvro scenario(int maxTemperature, ScenarioConditionAvro... others) {
        List<ScenarioConditionAvro> conditions = new ArrayList<>(List.of(others));
        conditions.add(condition("climate", ConditionTypeAvro.TEMPERATURE, ConditionOperationAvro.LOWER_THAN,
                maxTemperature));
        return new ScenarioAddedEventAvro("heating", conditions,
                List.of(new DeviceActionAvro("heater", ActionTypeAvro.ACTIVATE, null)));
    }

    private static ScenarioConditionAvro condition(String sensorId, ConditionTypeAvro type,
                                                   ConditionOperationAvro operation, Object value) {
        return new ScenarioConditionAvro(sensorId, type, operation, value);
    }

    private static SensorsSnapshotAvro snapshot(String hubId, int temperature, int humidity, boolean motion) {
        Instant now = Instant.now();
        return new SensorsSnapshotAvro(hubId, now, Map.of(
                "climate", new SensorStateAvro(now, new ClimateSensorAvro(temperature, humidity, 400)),
                "motion", new SensorStateAvro(now, new MotionSensorAvro(1, motion, 220))));
    }
}
