package ru.yandex.practicum.collector.dto.hub;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString(callSuper = true)
public final class DeviceRemovedEvent extends HubEvent {

    @NotBlank
    private String id;
}
