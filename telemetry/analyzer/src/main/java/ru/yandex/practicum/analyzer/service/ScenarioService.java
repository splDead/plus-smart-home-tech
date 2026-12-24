package ru.yandex.practicum.analyzer.service;

import com.google.protobuf.Timestamp;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class ScenarioService {

    private final ScenarioRepository scenarioRepository;

    @Transactional(readOnly = true)
    public List<DeviceActionRequest> findActions(SensorsSnapshotAvro snapshot) {
        return scenarioRepository.findByHubId(snapshot.getHubId()).stream()
                .filter(scenario -> isActivated(scenario, snapshot.getSensorsState()))
                .flatMap(scenario -> scenario.getActions().stream().map(action -> toRequest(scenario, action)))
                .toList();
    }

    private static boolean isActivated(Scenario scenario, Map<String, SensorStateAvro> states) {
        return !scenario.getConditions().isEmpty() && scenario.getConditions().stream()
                .allMatch(c -> isMet(c.getCondition(), states.get(c.getSensor().getId())));
    }

    private static boolean isMet(Condition condition, SensorStateAvro state) {
        Integer actual = state == null ? null : readValue(condition.getType(), state.getData());
        if (actual == null || condition.getValue() == null) {
            return false;
        }
        int comparison = actual.compareTo(condition.getValue());
        return switch (condition.getOperation()) {
            case EQUALS -> comparison == 0;
            case GREATER_THAN -> comparison > 0;
            case LOWER_THAN -> comparison < 0;
        };
    }

    private static Integer readValue(ConditionTypeAvro type, Object data) {
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro s ? toInteger(s.getMotion()) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro s ? (Integer) s.getLuminosity() : null;
            case SWITCH -> data instanceof SwitchSensorAvro s ? toInteger(s.getState()) : null;
            case TEMPERATURE -> switch (data) {
                case ClimateSensorAvro s -> (Integer) s.getTemperatureC();
                case TemperatureSensorAvro s -> (Integer) s.getTemperatureC();
                default -> null;
            };
            case CO2LEVEL -> data instanceof ClimateSensorAvro s ? (Integer) s.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro s ? (Integer) s.getHumidity() : null;
        };
    }

    private static Integer toInteger(boolean value) {
        return value ? 1 : 0;
    }

    private static DeviceActionRequest toRequest(Scenario scenario, ScenarioAction scenarioAction) {
        DeviceActionProto.Builder action = DeviceActionProto.newBuilder()
                .setSensorId(scenarioAction.getSensor().getId())
                .setType(ActionTypeProto.valueOf(scenarioAction.getAction().getType().name()));
        if (scenarioAction.getAction().getValue() != null) {
            action.setValue(scenarioAction.getAction().getValue());
        }
        Instant now = Instant.now();
        return DeviceActionRequest.newBuilder()
                .setHubId(scenario.getHubId())
                .setScenarioName(scenario.getName())
                .setAction(action)
                .setTimestamp(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()))
                .build();
    }
}
