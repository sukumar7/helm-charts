package com.modelfabric.service.server.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelfabric.service.service.ContentFilterService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;

/**
 * Service for validating content streams
 */
@Service
public class StreamValidationService {
    
    private static final Logger log = LoggerFactory.getLogger(StreamValidationService.class);
    
    private final WebClient validationServiceClient;
    private final ObjectMapper objectMapper;
    private final ContentFilterService contentFilterService;
    private final StreamValidationConfig config;
    
    public StreamValidationService(WebClient.Builder webClientBuilder,
                                 ObjectMapper objectMapper,
                                 ContentFilterService contentFilterService,
                                 StreamValidationConfig config) {
        this.objectMapper = objectMapper;
        this.contentFilterService = contentFilterService;
        this.config = config;
        
        this.validationServiceClient = webClientBuilder
            .baseUrl(config.getProtocol() + "://" + config.getHost() + ":" + config.getPort())
            .build();
    }
    
    /**
     * Validate content with retry logic and timeout
     */
    public Mono<String> validateContent(String content, 
                                       String tenant, 
                                       boolean isRequest, 
                                       HttpHeaders originalHeaders) {
        if (!config.isEnabled()) {
            return Mono.just("");
        }
        
        String validationUri = config.getBasePath() + "/" + tenant + "/analyze";
        
        String payload = createValidationPayload(content, isRequest);
        if (payload == null) {
            return Mono.just("");
        }
        
        return validationServiceClient.post()
            .uri(validationUri)
            .contentType(MediaType.APPLICATION_JSON)
            .headers(h -> h.addAll(originalHeaders))
            .bodyValue(payload)
            .retrieve()
            .bodyToMono(String.class)
            .map(contentFilterService::extractIfUnsafe)
            .defaultIfEmpty("")
            .timeout(Duration.ofSeconds(config.getTimeoutSeconds()))
            .retryWhen(Retry.backoff(config.getMaxRetries(), Duration.ofSeconds(1))
                .filter(throwable -> {
                    log.warn("Retrying validation due to: {}", throwable.getMessage());
                    return true;
                }))
            .onErrorResume(ex -> {
                log.error("Validation service error after retries (isRequest={}): {}", isRequest, ex.getMessage());
                return Mono.just(""); // Continue processing on validation service errors
            })
            .subscribeOn(Schedulers.boundedElastic());
    }
    
    /**
     * Check if content should be validated based on configuration
     */
    public boolean shouldValidate(boolean isRequest) {
        if (!config.isEnabled()) {
            return false;
        }
        
        if (isRequest) {
            return true; // Always validate requests
        }
        
        return config.isValidateChunks() || config.isValidateFullResponse();
    }
    
    /**
     * Create validation payload
     */
    private String createValidationPayload(String content, boolean isRequest) {
        try {
            var requestJson = objectMapper.createObjectNode();
            requestJson.put("text", content);
            requestJson.put("source", isRequest ? "request" : "response");
            return objectMapper.writeValueAsString(requestJson);
        } catch (JsonProcessingException e) {
            log.warn("Failed to create validation payload: {}", e.getMessage());
            return null;
        }
    }
    
    /**
     * Build content filter event for SSE streams
     */
    public String buildContentFilterEvent(String filteredJson) {
        return "data: {\"choices\":[{\"content_filter_results\":" +
            filteredJson +
            ",\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n";
    }
}