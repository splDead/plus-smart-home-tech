package ru.yandex.practicum.analyzer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.context.ConfigurableApplicationContext;
import ru.yandex.practicum.analyzer.processor.HubEventProcessor;
import ru.yandex.practicum.analyzer.processor.SnapshotProcessor;

@Slf4j
@SpringBootApplication
@ConfigurationPropertiesScan
public class AnalyzerApp {

    public static void main(String[] args) {
        ConfigurableApplicationContext context = SpringApplication.run(AnalyzerApp.class, args);
        HubEventProcessor hubEventProcessor = context.getBean(HubEventProcessor.class);
        SnapshotProcessor snapshotProcessor = context.getBean(SnapshotProcessor.class);

        new Thread(() -> runOrClose(hubEventProcessor, context), "HubEventHandlerThread").start();
        runOrClose(snapshotProcessor, context);
    }

    private static void runOrClose(Runnable processor, ConfigurableApplicationContext context) {
        try {
            processor.run();
        } catch (Throwable e) {
            log.error("{} failed, stopping the service", processor.getClass().getSimpleName(), e);
            context.close();
        }
    }
}
