package ru.yandex.practicum.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.analyzer.model.Action;
import ru.yandex.practicum.analyzer.model.Condition;
import ru.yandex.practicum.analyzer.model.Scenario;
import ru.yandex.practicum.analyzer.model.ScenarioAction;
import ru.yandex.practicum.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.analyzer.model.Sensor;
import ru.yandex.practicum.analyzer.repository.ActionRepository;
import ru.yandex.practicum.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.analyzer.repository.SensorRepository;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {

    private final SensorRepository sensorRepository;
    private final ScenarioRepository scenarioRepository;
    private final ConditionRepository conditionRepository;
    private final ActionRepository actionRepository;

    @Transactional
    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> addSensor(hubId, added.getId());
            case DeviceRemovedEventAvro removed -> removeSensor(hubId, removed.getId());
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarioRepository.findByHubIdAndName(hubId, removed.getName()).ifPresent(this::deleteScenario);
            default -> log.warn("Unknown hub event: {}", event);
        }
    }

    private void addSensor(String hubId, String sensorId) {
        if (!sensorRepository.existsById(sensorId)) {
            sensorRepository.save(new Sensor(sensorId, hubId));
        }
    }

    private void removeSensor(String hubId, String sensorId) {
        sensorRepository.findByIdAndHubId(sensorId, hubId).ifPresent(sensor -> {
            scenarioRepository.findByHubId(hubId).stream()
                    .filter(scenario -> scenario.usesSensor(sensorId))
                    .forEach(scenario -> {
                        log.info("Deleting scenario '{}' of hub {}: sensor {} was removed",
                                scenario.getName(), hubId, sensorId);
                        deleteScenario(scenario);
                    });
            sensorRepository.delete(sensor);
        });
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = Stream.concat(
                event.getConditions().stream().map(ScenarioConditionAvro::getSensorId),
                event.getActions().stream().map(DeviceActionAvro::getSensorId)).collect(Collectors.toSet());
        Map<String, Sensor> sensors = sensorRepository.findByIdInAndHubId(sensorIds, hubId).stream()
                .collect(Collectors.toMap(Sensor::getId, Function.identity()));
        if (sensors.size() != sensorIds.size()) {
            log.warn("Scenario '{}' of hub {} is ignored: it refers to unknown sensors", event.getName(), hubId);
            return;
        }

        Scenario scenario = scenarioRepository.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> scenarioRepository.save(new Scenario(hubId, event.getName())));
        clear(scenario);
        event.getConditions().forEach(c -> scenario.getConditions().add(new ScenarioCondition(
                sensors.get(c.getSensorId()),
                conditionRepository.save(new Condition(c.getType(), c.getOperation(), toInteger(c.getValue()))))));
        event.getActions().forEach(a -> scenario.getActions().add(new ScenarioAction(
                sensors.get(a.getSensorId()),
                actionRepository.save(new Action(a.getType(), a.getValue())))));
    }

    private void deleteScenario(Scenario scenario) {
        clear(scenario);
        scenarioRepository.delete(scenario);
    }

    private void clear(Scenario scenario) {
        List<Condition> conditions = scenario.getConditions().stream().map(ScenarioCondition::getCondition).toList();
        List<Action> actions = scenario.getActions().stream().map(ScenarioAction::getAction).toList();
        scenario.getConditions().clear();
        scenario.getActions().clear();
        conditionRepository.deleteAll(conditions);
        actionRepository.deleteAll(actions);
    }

    private static Integer toInteger(Object value) {
        return value instanceof Boolean bool ? Integer.valueOf(bool ? 1 : 0) : (Integer) value;
    }
}
