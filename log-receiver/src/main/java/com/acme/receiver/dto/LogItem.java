package com.acme.receiver.dto;

import jakarta.validation.constraints.NotBlank;
import java.util.Map;

public record LogItem(
        @NotBlank String timestamp,
        @NotBlank String level,
        @NotBlank String logger,
        String thread,
        @NotBlank String message,
        Map<String, String> mdc,
        String app,
        String env,
        String host,
        Map<String, Object> exception
) {}
