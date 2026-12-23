package ru.yandex.practicum.analyzer.processor;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.analyzer.service.HubRouterClient;
import ru.yandex.practicum.analyzer.service.ScenarioService;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Map;

@Component
public class SnapshotProcessor extends KafkaProcessor<SensorsSnapshotAvro> {

    private final ScenarioService scenarioService;
    private final HubRouterClient hubRouterClient;

    public SnapshotProcessor(AnalyzerProperties properties, ScenarioService scenarioService,
                             HubRouterClient hubRouterClient) {
        super(properties.kafka().bootstrapServers(), properties.kafka().snapshots(),
                SensorsSnapshotAvro.getClassSchema());
        this.scenarioService = scenarioService;
        this.hubRouterClient = hubRouterClient;
    }

    @Override
    protected void process(ConsumerRecords<String, SensorsSnapshotAvro> records) {
        for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
            if (!isRunning()) {
                return;
            }
            scenarioService.findActions(record.value()).forEach(hubRouterClient::send);
            commit(Map.of(new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1)));
        }
    }
}
