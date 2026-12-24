package ru.yandex.practicum.analyzer.service;

import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class HubRouterClient {

    private final HubRouterControllerBlockingStub hubRouter;
    private final long timeoutMillis;

    public HubRouterClient(@GrpcClient("hub-router") HubRouterControllerBlockingStub hubRouter,
                           AnalyzerProperties properties) {
        this.hubRouter = hubRouter;
        this.timeoutMillis = properties.hubRouterTimeout().toMillis();
    }

    public void send(DeviceActionRequest request) {
        try {
            hubRouter.withDeadlineAfter(timeoutMillis, TimeUnit.MILLISECONDS).handleDeviceAction(request);
            log.info("Hub {}: scenario '{}', action {} sent to device {}", request.getHubId(),
                    request.getScenarioName(), request.getAction().getType(), request.getAction().getSensorId());
        } catch (StatusRuntimeException e) {
            log.error("Failed to send action of scenario '{}' to hub {}",
                    request.getScenarioName(), request.getHubId(), e);
        }
    }
}
