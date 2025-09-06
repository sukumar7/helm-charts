package com.modelfabric.service.service;

import org.springframework.stereotype.Service;

@Service
public class ContentFilterService {
    // Simplified: return input if it contains marker "UNSAFE", else empty string
    public String extractIfUnsafe(String validationResponseJson) {
        if (validationResponseJson == null) {
            return "";
        }
        return validationResponseJson.contains("UNSAFE") ? validationResponseJson : "";
    }
}

