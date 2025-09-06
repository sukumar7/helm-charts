package com.modelfabric.service.server.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Configuration properties for stream validation
 */
@Configuration
@ConfigurationProperties(prefix = "ai-trust-service")
public class StreamValidationConfig {
    
    private String host = "ai-trust-service.ai-trust-service.svc.cluster.local";
    private int port = 8000;
    private String protocol = "http";
    private String basePath = "/api/v1";
    private boolean enabled = false;
    private int timeoutSeconds = 30;
    private int maxRetries = 3;
    private int bufferSize = 8192;
    private boolean validateChunks = true;
    private boolean validateFullResponse = true;
    
    // Getters and setters
    public String getHost() {
        return host;
    }
    
    public void setHost(String host) {
        this.host = host;
    }
    
    public int getPort() {
        return port;
    }
    
    public void setPort(int port) {
        this.port = port;
    }
    
    public String getProtocol() {
        return protocol;
    }
    
    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }
    
    public String getBasePath() {
        return basePath;
    }
    
    public void setBasePath(String basePath) {
        this.basePath = basePath;
    }
    
    public boolean isEnabled() {
        return enabled;
    }
    
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }
    
    public int getTimeoutSeconds() {
        return timeoutSeconds;
    }
    
    public void setTimeoutSeconds(int timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }
    
    public int getMaxRetries() {
        return maxRetries;
    }
    
    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }
    
    public int getBufferSize() {
        return bufferSize;
    }
    
    public void setBufferSize(int bufferSize) {
        this.bufferSize = bufferSize;
    }
    
    public boolean isValidateChunks() {
        return validateChunks;
    }
    
    public void setValidateChunks(boolean validateChunks) {
        this.validateChunks = validateChunks;
    }
    
    public boolean isValidateFullResponse() {
        return validateFullResponse;
    }
    
    public void setValidateFullResponse(boolean validateFullResponse) {
        this.validateFullResponse = validateFullResponse;
    }
}